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
//!
//! **A PAGE IS CUT BY BYTES BEFORE ROWS** (erratum, yaadgaar #1446). A page
//! holds the longest key-ordered prefix whose encoded response, its
//! `next_page_token` included, fits
//! [`LIST_RESPONSE_BUDGET`](crate::embedding::LIST_RESPONSE_BUDGET), the
//! bound `ListEmbeddingWork` has: `fit` measures each row with prost's
//! `encoded_len`. A single row over the budget comes back alone and whole,
//! with a token when more rows follow, so the drain never stalls on it.
//!
//! **THE PAGE IS READ LENGTH FIRST** (yaadgaar #1447), as `ListEmbeddingWork`
//! reads (`crate::embedding`, `work_once`). The first read returns every
//! column but `content`, and `octet_length(content)` in its place, which
//! reads the TOAST pointer and not the value. `fit` cuts the page from those
//! lengths. The second read returns the content of that prefix alone: the
//! same key range and order, `LIMIT` the page's row count. Both reads run in
//! one REPEATABLE READ, READ ONLY transaction, so those rows are exactly the
//! prefix (each key is checked) and each content belongs to the version
//! returned beside it. A call holds at most one page's content, not
//! `page_size + 1` contents of up to 4 MiB each.

use prost::Message as _;
use sqlx::types::Json;
use sqlx::{Postgres, Transaction};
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
use crate::service::{envelope, MemoryDb, SERVICE};
use crate::sql::{engine, no_nul, retrying, tel_scope, Failure};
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
        let after = after.as_ref().map(|(id, v)| (id.as_str(), *v));
        retrying(deadline, || self.page_once(after, limit, deadline)).await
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

/// The page token for a page whose last row is `last`.
fn token(last: &GraphOutboxRow) -> String {
    format!("{}{TOKEN_SEPARATOR}{}", last.memory_id, last.version)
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

mod page;
#[cfg(test)]
mod tests;

#[cfg(test)]
use page::fit;
pub use page::{explain, explain_columns, explain_content};
