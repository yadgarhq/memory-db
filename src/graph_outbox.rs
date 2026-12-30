//! The graph outbox (plan M29, MO8 (c), yaadgaar #1127): the row each write
//! adds in its own transaction, and `ListGraphOutbox` and `AckGraphOutbox`,
//! the two verbs `memory`'s graph drain calls.
//!
//! **THE ROW IS WRITTEN IN THE WRITE'S TRANSACTION.** `CreateMemory`, an
//! `UpdateMemory` whose mask holds `content` or `tags`, and `DeleteMemory`
//! each call [`index`] or [`forget`] after their `memory` statement and
//! before the claim's `record`, so the row, the write and its claim commit
//! together or not at all (ADR-1723: at least once). A replay answers from
//! the claim before the statement runs, so it writes no second row. A
//! refused write rolls back before it reaches the insert. `AdjustHeat`,
//! `SetEmbedding` and an update of other fields write no row.
//!
//! **THE ROW IS THE SNAPSHOT** (#1127 Q1 (a)): the `Meta` as stored at that
//! version, encoded, on every row; the content and the tag ids on INDEX rows.
//! The drain builds the job from the row alone.
//!
//! **LOCK ORDER.** A write takes its claim row, then its `memory` row, then
//! inserts its outbox row, then records the claim. The outbox insert is a NEW
//! primary key `(id, version)`: no other transaction can hold it, because a
//! second writer at the same version waits on the `memory` row first and its
//! compare-and-set then matches nothing. The table has no foreign key, so
//! the insert takes no lock on `memory`. The M21 sweeps lock `memory` and
//! `memory_write` rows only, `SKIP LOCKED`, and never touch this table. So
//! the insert adds no edge to a lock graph the sweeps are in. The one new
//! contention is ack against ack: every replica drains the same rows. An ack
//! locks its rows in `(memory_id, version)` order, so two overlapping acks
//! wait on each other in one direction and never deadlock.
//!
//! **EVERY OWNER, EVERY PROJECT.** Both verbs' `Scope` is telemetry only
//! (MO16): it is not checked with `scope_of`. memory-db admits both from
//! `memory`'s client certificate name alone ([`crate::caller`]), before any
//! validation and before any connection is taken.
//!
//! **KEYSET ON THE PRIMARY KEY.** The page token is the last row's
//! `<memory_id>/<version>`. The page query compares `(memory_id, version)` as
//! a row and orders by the same pair, under the column's one collation, so it
//! is a range read of `memory_graph_outbox_pkey` with no sort.

use prost::Message as _;
use sqlx::types::Json;
use sqlx::{PgPool, Postgres, Row as _, Transaction};
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::caller::admit;
use crate::pb::yadgar::common::v1::Meta;
use crate::pb::yadgar::memory::v1::{
    AckGraphOutboxRequest, AckGraphOutboxResponse, GraphOutboxKind, GraphOutboxRow,
    ListGraphOutboxRequest, ListGraphOutboxResponse,
};
use crate::rows::timestamp;
use crate::service::{envelope, MemoryDb, SERVICE};
use crate::sql::{engine, fetch_all, internal, no_nul, retrying, tel_scope, Builder, Failure};
use crate::txn;

/// The RPC names, on the call record and in the gate's refusal.
const LIST_RPC: &str = "ListGraphOutbox";
const ACK_RPC: &str = "AckGraphOutbox";
/// `ListGraphOutboxRequest.page_size`: 0 gives 500, above 1,000 gives 1,000.
const DEFAULT_PAGE: i32 = 500; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const MAX_PAGE: i32 = 1_000; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
/// `AckGraphOutboxRequest.keys`: 0 to 1,000.
pub const MAX_ACK_KEYS: usize = 1_000; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
/// Every id memory-db issues is this prefix and a hyphenated UUIDv7.
const ID_PREFIX: &str = "yadgar:memory:";
/// Between the id and the version in a page token. No issued id holds it.
const TOKEN_SEPARATOR: char = '/';

/// The INDEX row for a create or a content or tags update, inside that
/// write's transaction: the `Meta` it answers with, and the content and tag
/// ids stored at `meta.version`.
pub(crate) async fn index(
    tx: &mut Transaction<'_, Postgres>,
    meta: &Meta,
    content: &str,
    tags: &[String],
) -> Result<(), Failure> {
    insert(
        tx,
        meta,
        GraphOutboxKind::Index,
        Some(content),
        Some(Json(tags)),
    )
    .await
}

/// The FORGET row for a delete, inside its transaction: the `Meta` of the
/// row as stored at the version the delete wrote, and no content or tags.
pub(crate) async fn forget(tx: &mut Transaction<'_, Postgres>, meta: &Meta) -> Result<(), Failure> {
    insert(tx, meta, GraphOutboxKind::Forget, None, None).await
}

async fn insert(
    tx: &mut Transaction<'_, Postgres>,
    meta: &Meta,
    kind: GraphOutboxKind,
    content: Option<&str>,
    tags: Option<Json<&[String]>>,
) -> Result<(), Failure> {
    let version = i64::try_from(meta.version)
        .map_err(|_| Failure::Status(Status::internal("storage error")))?;
    sqlx::query(
        "INSERT INTO memory_graph_outbox (memory_id, version, kind, meta, content, tags) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(&meta.id)
    .bind(version)
    .bind(kind as i16)
    .bind(meta.encode_to_vec())
    .bind(content)
    .bind(tags)
    .execute(&mut **tx)
    .await
    .map_err(engine)?;
    Ok(())
}

impl MemoryDb {
    /// `ListGraphOutbox` as `caller`: the gate, then the page bounds and the
    /// token, then one read.
    ///
    /// Public so `tests/graph_outbox.rs` can drive the gate with a chosen
    /// name. The trait method is the only path a network caller has, and it
    /// always passes the name the handshake verified.
    pub async fn list_graph_outbox_as(
        &self,
        caller: Option<&str>,
        request: Request<ListGraphOutboxRequest>,
    ) -> Result<Response<ListGraphOutboxResponse>, Status> {
        let call = Call::start(
            SERVICE,
            LIST_RPC,
            Kind::Read,
            tel_scope(&request.get_ref().scope),
        );
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        call.run(
            async move {
                admit(LIST_RPC, caller)?;
                self.outbox_page(req, deadline).await
            },
            |r| envelope(r, r.rows.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    /// `AckGraphOutbox` as `caller`: the gate, then the key checks, then one
    /// delete. Public for the same reason as [`Self::list_graph_outbox_as`].
    pub async fn ack_graph_outbox_as(
        &self,
        caller: Option<&str>,
        request: Request<AckGraphOutboxRequest>,
    ) -> Result<Response<AckGraphOutboxResponse>, Status> {
        let call = Call::start(
            SERVICE,
            ACK_RPC,
            Kind::Write,
            tel_scope(&request.get_ref().scope),
        );
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        call.run(
            async move {
                admit(ACK_RPC, caller)?;
                self.ack(req, deadline).await
            },
            |r| envelope(r, 0),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn outbox_page(
        &self,
        req: ListGraphOutboxRequest,
        deadline: Deadline,
    ) -> Result<ListGraphOutboxResponse, Status> {
        let limit = page_size(req.page_size)?;
        let after = after(&req.page_token)?;
        let found = fetch_all(&self.pool, deadline, || {
            page_query("", after.as_ref().map(|(id, v)| (id.as_str(), *v)), limit)
        })
        .await?;
        let more = found.len() > limit as usize;
        let rows = found
            .iter()
            .take(limit as usize)
            .map(row)
            .collect::<Result<Vec<_>, Status>>()?;
        let next_page_token = match rows.last() {
            Some(last) if more => format!("{}{TOKEN_SEPARATOR}{}", last.memory_id, last.version),
            _ => String::new(),
        };
        Ok(ListGraphOutboxResponse {
            rows,
            next_page_token,
        })
    }

    async fn ack(
        &self,
        req: AckGraphOutboxRequest,
        deadline: Deadline,
    ) -> Result<AckGraphOutboxResponse, Status> {
        let (ids, versions) = keys(&req)?;
        if !ids.is_empty() {
            retrying(deadline, || self.ack_once(&ids, &versions, deadline)).await?;
        }
        Ok(AckGraphOutboxResponse {})
    }

    /// One statement. The inner `SELECT ... ORDER BY ... FOR UPDATE` locks
    /// the named rows in key order (the module docs' lock order); a row a
    /// peer's ack deleted first is passed by once the peer commits.
    async fn ack_once(
        &self,
        ids: &[String],
        versions: &[i64],
        deadline: Deadline,
    ) -> Result<(), Failure> {
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut tx = held.begin_write(deadline).await?;
        sqlx::query(
            "DELETE FROM memory_graph_outbox WHERE ctid IN (\
             SELECT o.ctid FROM memory_graph_outbox o \
             JOIN UNNEST($1::text[], $2::bigint[]) AS k(memory_id, version) \
             ON o.memory_id = k.memory_id AND o.version = k.version \
             ORDER BY o.memory_id, o.version FOR UPDATE OF o)",
        )
        .bind(ids)
        .bind(versions)
        .execute(&mut *tx)
        .await
        .map_err(engine)?;
        tx.commit().await.map_err(engine)?;
        Ok(())
    }
}

/// The checked keys, sorted and with repeats removed, as two arrays.
///
/// More than [`MAX_ACK_KEYS`], a version of 0, or a NUL in an id (PostgreSQL
/// stores no NUL in text, so the bind would fail as INTERNAL) is
/// `INVALID_ARGUMENT`, before anything is read. A version above `BIGINT`
/// names no row, so it is dropped as a key with no row.
fn keys(req: &AckGraphOutboxRequest) -> Result<(Vec<String>, Vec<i64>), Status> {
    if req.keys.len() > MAX_ACK_KEYS {
        return Err(Status::invalid_argument(format!(
            "keys holds {}; at most {MAX_ACK_KEYS} are allowed",
            req.keys.len()
        )));
    }
    let mut checked = Vec::with_capacity(req.keys.len());
    for key in &req.keys {
        if key.version == 0 {
            return Err(Status::invalid_argument(format!(
                "the key for {:?} has version 0; a version is 1 or more",
                key.memory_id
            )));
        }
        no_nul("keys.memory_id", &key.memory_id)?;
        if let Ok(version) = i64::try_from(key.version) {
            checked.push((key.memory_id.clone(), version));
        }
    }
    checked.sort();
    checked.dedup();
    Ok(checked.into_iter().unzip())
}

fn row(row: &sqlx::postgres::PgRow) -> Result<GraphOutboxRow, Status> {
    let version: i64 = row.try_get("version").map_err(internal)?;
    let meta: Vec<u8> = row.try_get("meta").map_err(internal)?;
    let tags: Option<Json<Vec<String>>> = row.try_get("tags").map_err(internal)?;
    let content: Option<String> = row.try_get("content").map_err(internal)?;
    Ok(GraphOutboxRow {
        memory_id: row.try_get("memory_id").map_err(internal)?,
        // The column's CHECK holds it at 1 or more.
        version: u64::try_from(version).map_err(|_| Status::internal("storage error"))?,
        kind: i32::from(row.try_get::<i16, _>("kind").map_err(internal)?),
        meta: Some(Meta::decode(meta.as_slice()).map_err(|e| {
            tracing::error!(error = %e, "memory-db stored an outbox meta it cannot decode");
            Status::internal("storage error")
        })?),
        content: content.unwrap_or_default(),
        tags: tags.map(|t| t.0).unwrap_or_default(),
        created_at: Some(timestamp(row.try_get("created_us").map_err(internal)?)),
    })
}

/// The page query, after `prefix` (`""` to run it, `"EXPLAIN "` to plan it).
/// One more row than the page, to learn whether a next page exists.
fn page_query(prefix: &str, after: Option<(&str, i64)>, limit: i32) -> Builder {
    let mut query = Builder::new(format!(
        "{prefix}SELECT memory_id, version, kind, meta, content, tags, \
         (EXTRACT(EPOCH FROM created_at) * 1000000)::BIGINT AS created_us \
         FROM memory_graph_outbox"
    ));
    if let Some((id, version)) = after {
        query.push(" WHERE (memory_id, version) > (");
        query.push_bind(id.to_string());
        query.push(", ");
        query.push_bind(version);
        query.push(")");
    }
    query.push(" ORDER BY memory_id, version LIMIT ");
    query.push_bind(i64::from(limit) + 1);
    query
}

/// The engine's plan for the page query, as text, one line per plan row.
///
/// For `tests/graph_outbox.rs`, which asserts that a page reads the
/// primary-key range from the token onward and sorts nothing. It plans the
/// same statement the RPC runs.
pub async fn explain(
    pool: &PgPool,
    after: Option<(&str, u64)>,
    page_size: i32,
) -> Result<String, sqlx::Error> {
    let after = after.map(|(id, v)| (id, i64::try_from(v).unwrap_or(i64::MAX)));
    let rows = page_query("EXPLAIN ", after, page_size)
        .build()
        .fetch_all(pool)
        .await?;
    let lines = rows
        .iter()
        .map(|row| row.try_get::<String, _>(0))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(lines.join("\n"))
}

/// 0 gives 500, above 1,000 gives 1,000, and a negative size is refused
/// before anything is read (`ListGraphOutboxRequest`).
fn page_size(requested: i32) -> Result<i32, Status> {
    match requested {
        n if n < 0 => Err(Status::invalid_argument(format!(
            "page_size is {n}; it must be 0 or more"
        ))),
        0 => Ok(DEFAULT_PAGE),
        n if n > MAX_PAGE => Ok(MAX_PAGE),
        n => Ok(n),
    }
}

/// The key a page starts after, or `None` for the first page.
///
/// A token memory-db issued is a memory id ([`ID_PREFIX`] and a lowercase,
/// hyphenated UUID), [`TOKEN_SEPARATOR`], and a version from 1 to
/// `i64::MAX` in decimal with no sign or leading zero. Anything else answers
/// `INVALID_ARGUMENT` before anything is read. The token carries no
/// signature: a well-formed key that no page returned is a valid start, and
/// it reveals nothing, because the gate admits `memory` alone.
fn after(token: &str) -> Result<Option<(String, i64)>, Status> {
    if token.is_empty() {
        return Ok(None);
    }
    let unreadable = || {
        Status::invalid_argument(
            "page_token is not a token memory-db issued; send the next_page_token of the \
             previous page, or an empty token for the first page",
        )
    };
    let (id, version) = token.rsplit_once(TOKEN_SEPARATOR).ok_or_else(unreadable)?;
    let id_ok = id.strip_prefix(ID_PREFIX).is_some_and(|uuid| {
        uuid::Uuid::parse_str(uuid).is_ok_and(|parsed| parsed.hyphenated().to_string() == uuid)
    });
    let version = version
        .parse::<i64>()
        .ok()
        .filter(|v| *v >= 1 && v.to_string() == version)
        .ok_or_else(unreadable)?;
    if !id_ok {
        return Err(unreadable());
    }
    Ok(Some((id.to_string(), version)))
}

#[cfg(test)]
mod tests {
    use super::{after, keys, page_size};
    use crate::pb::yadgar::memory::v1::{AckGraphOutboxRequest, OutboxKey};
    use tonic::Code;

    const ID: &str = "yadgar:memory:0192f3c1-8a4e-7c2d-9b11-00000000000a";

    #[test]
    fn page_sizes() {
        assert_eq!(page_size(0).ok(), Some(500));
        assert_eq!(page_size(1).ok(), Some(1));
        assert_eq!(page_size(1_000).ok(), Some(1_000));
        assert_eq!(page_size(5_000).ok(), Some(1_000));
        assert_eq!(page_size(-1).unwrap_err().code(), Code::InvalidArgument);
    }

    #[test]
    fn tokens() {
        assert_eq!(after("").ok(), Some(None));
        assert_eq!(
            after(&format!("{ID}/2")).ok(),
            Some(Some((ID.to_string(), 2)))
        );
        for bad in [
            "x".to_string(),
            ID.to_string(),
            format!("{ID}/"),
            format!("{ID}/0"),
            format!("{ID}/01"),
            format!("{ID}/+1"),
            format!("{ID}/-1"),
            format!("{ID}/9223372036854775808"),
            format!("{}/1", ID.to_ascii_uppercase()),
            "yadgar:task:0192f3c1-8a4e-7c2d-9b11-00000000000a/1".to_string(),
        ] {
            assert_eq!(
                after(&bad).unwrap_err().code(),
                Code::InvalidArgument,
                "{bad}"
            );
        }
    }

    fn key(id: &str, version: u64) -> OutboxKey {
        OutboxKey {
            memory_id: id.into(),
            version,
        }
    }

    #[test]
    fn ack_keys_are_sorted_deduplicated_and_bounded() {
        let req = AckGraphOutboxRequest {
            scope: None,
            keys: vec![key("b", 1), key("a", 2), key("b", 1), key("a", u64::MAX)],
        };
        let (ids, versions) = keys(&req).expect("keys");
        assert_eq!(ids, ["a", "b"]);
        assert_eq!(versions, [2, 1]);
        let zero = AckGraphOutboxRequest {
            scope: None,
            keys: vec![key("a", 1), key("b", 0)],
        };
        assert_eq!(keys(&zero).unwrap_err().code(), Code::InvalidArgument);
        let many = AckGraphOutboxRequest {
            scope: None,
            keys: (0..1_001).map(|i| key(&i.to_string(), 1)).collect(),
        };
        assert_eq!(keys(&many).unwrap_err().code(), Code::InvalidArgument);
    }
}
