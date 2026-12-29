//! `ListEmbeddingWork` and `SetEmbedding` (plan M18, ADR-1639, MO5 (a),
//! MO16 (a)): the two verbs `memory`'s embedding worker calls.
//!
//! **EVERY OWNER, EVERY PROJECT.** Both verbs' `Scope` is telemetry only
//! (MO16): no field of it is reach, and it is not checked with `scope_of`,
//! which would refuse a `Scope` that names no user. memory-db admits both
//! from `memory`'s client certificate name alone ([`crate::caller`]), and the
//! gate runs before any validation and before any connection is taken.
//!
//! **LIVE ROWS ONLY** ([`LIVE`], ADR-1637), on both verbs.
//!
//! **`ListEmbeddingWork` IS A READ IN ONE SNAPSHOT.** It reads the ids,
//! versions and content lengths first, decides the longest id-ordered prefix
//! that fits [`LIST_RESPONSE_BUDGET`], then reads the content of that prefix
//! alone. Both reads run in one REPEATABLE READ, READ ONLY transaction, so
//! the content belongs to the version returned beside it. Reading all 256
//! contents at once could hold 1 GiB; this holds at most one response.
//!
//! **`SetEmbedding` IS A COMPARE-AND-SET ON `version` THAT CHANGES NO
//! VERSION** (D8's stated exception, as `AdjustHeat`'s). One `UPDATE` with
//! `version = for_version` in its `WHERE`: at READ COMMITTED a concurrent
//! `UpdateMemory` either commits first, and the `UPDATE` re-checks the new
//! version and matches nothing, or commits after, and clears the vector this
//! verb wrote (the content-clears-embedding rule in `write::cas`). Either way
//! no vector stays on text it was not made from.

use prost::encoding::encoded_len_varint;
use sqlx::Row as _;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::caller::admit;
use crate::pb::yadgar::memory::v1::{
    EmbeddingWork, ListEmbeddingWorkRequest, ListEmbeddingWorkResponse, SetEmbeddingRequest,
    SetEmbeddingResponse,
};
use crate::service::{envelope, MemoryDb, SERVICE};
use crate::sql::{engine, internal, no_nul, retrying, tel_scope, Builder, Failure, LIVE};
use crate::txn;

/// The width of `memory.embedding` (migration 4): all-MiniLM-L6-v2's 384
/// dimensions.
pub const VECTOR_WIDTH: usize = 384; // ADR-0569-EXCEPTION(CC): ruled by ADR-1875 (MO6), not a tunable.
/// The most bytes one `ListEmbeddingWorkResponse` encodes to.
pub const LIST_RESPONSE_BUDGET: usize = 4_194_304; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
/// `ListEmbeddingWorkRequest.limit`: 0 gives 64, above 256 gives 256.
const DEFAULT_LIMIT: i32 = 64; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const MAX_LIMIT: i32 = 256; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.

/// The RPC names, on the call record and in the gate's refusal.
const LIST_RPC: &str = "ListEmbeddingWork";
const SET_RPC: &str = "SetEmbedding";

impl MemoryDb {
    /// `ListEmbeddingWork` as `caller`: the gate, then the bounds, then one
    /// snapshot read.
    ///
    /// Public so `tests/embedding.rs` can drive the gate with a chosen name.
    /// The trait method is the only path a network caller has, and it always
    /// passes the name the handshake verified.
    pub async fn list_embedding_work_as(
        &self,
        caller: Option<&str>,
        request: Request<ListEmbeddingWorkRequest>,
    ) -> Result<Response<ListEmbeddingWorkResponse>, Status> {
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
                self.embedding_work(req, deadline).await
            },
            |r| envelope(r, r.work.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    /// `SetEmbedding` as `caller`: the gate, then the refusals, then one
    /// compare-and-set. Public for the same reason as
    /// [`MemoryDb::list_embedding_work_as`].
    pub async fn set_embedding_as(
        &self,
        caller: Option<&str>,
        request: Request<SetEmbeddingRequest>,
    ) -> Result<Response<SetEmbeddingResponse>, Status> {
        let call = Call::start(
            SERVICE,
            SET_RPC,
            Kind::Write,
            tel_scope(&request.get_ref().scope),
        );
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        call.run(
            async move {
                admit(SET_RPC, caller)?;
                self.set_embedding_rpc(req, deadline).await
            },
            |r| envelope(r, u32::from(r.written)),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn embedding_work(
        &self,
        req: ListEmbeddingWorkRequest,
        deadline: Deadline,
    ) -> Result<ListEmbeddingWorkResponse, Status> {
        let limit = limit(req.limit)?;
        required("checkpoint_sha256", &req.checkpoint_sha256)?;
        retrying(deadline, || {
            self.work_once(&req.checkpoint_sha256, limit, deadline)
        })
        .await
    }

    async fn work_once(
        &self,
        checkpoint: &str,
        limit: i32,
        deadline: Deadline,
    ) -> Result<ListEmbeddingWorkResponse, Failure> {
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut tx = held.begin_write(deadline).await?;
        // One snapshot for both reads. Allowed after `begin_write`'s
        // `SET LOCAL`: a SET takes no snapshot.
        sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await
            .map_err(engine)?;

        let mut query = Builder::new(format!(
            "SELECT id, version, octet_length(content)::BIGINT AS bytes FROM memory \
             WHERE {LIVE} AND (embedding IS NULL OR embedding_checkpoint_sha256 IS DISTINCT FROM "
        ));
        query.push_bind(checkpoint.to_string());
        query.push(") ORDER BY id LIMIT ");
        query.push_bind(i64::from(limit));
        let candidates = query
            .build()
            .fetch_all(&mut *tx)
            .await
            .map_err(engine)?
            .iter()
            .map(|row| {
                let version: i64 = row.try_get("version").map_err(internal)?;
                let bytes: i64 = row.try_get("bytes").map_err(internal)?;
                Ok(Candidate {
                    id: row.try_get("id").map_err(internal)?,
                    version: version as u64,
                    bytes: bytes as usize,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;

        let (fit, cut) = prefix(&candidates, LIST_RESPONSE_BUDGET);
        let chosen = &candidates[..fit];
        let mut work = Vec::with_capacity(fit);
        if !chosen.is_empty() {
            let ids: Vec<String> = chosen.iter().map(|c| c.id.clone()).collect();
            let rows = sqlx::query("SELECT id, content FROM memory WHERE id = ANY($1) ORDER BY id")
                .bind(&ids)
                .fetch_all(&mut *tx)
                .await
                .map_err(engine)?;
            if rows.len() != chosen.len() {
                tracing::error!("a snapshot read returned another row count");
                return Err(Status::internal("storage error").into());
            }
            for (candidate, row) in chosen.iter().zip(rows.iter()) {
                let id: String = row.try_get("id").map_err(internal)?;
                if id != candidate.id {
                    tracing::error!(%id, expected = %candidate.id, "a snapshot read lost a row");
                    return Err(Status::internal("storage error").into());
                }
                let mut content: String = row.try_get("content").map_err(internal)?;
                if let Some(max) = cut {
                    let end = floor_char_boundary(&content, max);
                    content.truncate(end);
                }
                work.push(EmbeddingWork {
                    id,
                    version: candidate.version,
                    content,
                });
            }
        }
        tx.commit().await.map_err(engine)?;
        Ok(ListEmbeddingWorkResponse { work })
    }

    async fn set_embedding_rpc(
        &self,
        req: SetEmbeddingRequest,
        deadline: Deadline,
    ) -> Result<SetEmbeddingResponse, Status> {
        no_nul("id", &req.id)?;
        width(&req.embedding)?;
        finite("embedding", &req.embedding)?;
        required("checkpoint_sha256", &req.checkpoint_sha256)?;
        required("model", &req.model)?;
        // A for_version above BIGINT's range names no row's version.
        let Ok(version) = i64::try_from(req.for_version) else {
            return Ok(SetEmbeddingResponse { written: false });
        };
        let vector = pgvector::Vector::from(req.embedding.clone());
        retrying(deadline, || async {
            let mut held = txn::acquire(&self.pool, deadline).await?;
            let mut tx = held.begin_write(deadline).await?;
            let done = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE memory SET embedding = $1, embedding_checkpoint_sha256 = $2, \
                 embedding_model = $3 WHERE id = $4 AND version = $5 AND {LIVE}"
            )))
            .bind(&vector)
            .bind(&req.checkpoint_sha256)
            .bind(&req.model)
            .bind(&req.id)
            .bind(version)
            .execute(&mut *tx)
            .await
            .map_err(engine)?;
            tx.commit().await.map_err(engine)?;
            Ok(SetEmbeddingResponse {
                written: done.rows_affected() == 1,
            })
        })
        .await
    }
}

/// One row `ListEmbeddingWork` may return, before its content is read.
struct Candidate {
    id: String,
    version: u64,
    bytes: usize,
}

/// How many of `candidates`, in order, fit in `budget` encoded bytes, and,
/// when not even the first fits, the content length in bytes to cut it to.
///
/// `(n, None)`: the first `n` fit whole (`n` is 0 only for no candidates).
/// `(1, Some(max))`: the first alone does not fit, and its content cut to at
/// most `max` bytes does.
fn prefix(candidates: &[Candidate], budget: usize) -> (usize, Option<usize>) {
    let mut total = 0;
    for (n, c) in candidates.iter().enumerate() {
        let framed = framed_len(&c.id, c.version, c.bytes);
        if total + framed > budget {
            if n > 0 {
                return (n, None);
            }
            let mut max = c.bytes.min(budget);
            while max > 0 && framed_len(&c.id, c.version, max) > budget {
                max -= 1;
            }
            return (1, Some(max));
        }
        total += framed;
    }
    (candidates.len(), None)
}

/// The bytes one `EmbeddingWork` adds to a `ListEmbeddingWorkResponse`: the
/// tag of field 1, the length prefix, and the message (protobuf encoding:
/// a field at its default value is not written).
fn framed_len(id: &str, version: u64, content_bytes: usize) -> usize {
    let field = |len: usize| {
        if len == 0 {
            0
        } else {
            1 + encoded_len_varint(len as u64) + len
        }
    };
    let version_len = if version == 0 {
        0
    } else {
        1 + encoded_len_varint(version)
    };
    let message = field(id.len()) + version_len + field(content_bytes);
    1 + encoded_len_varint(message as u64) + message
}

/// The largest index at most `max` that is a character boundary of `s`.
fn floor_char_boundary(s: &str, max: usize) -> usize {
    if max >= s.len() {
        return s.len();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    end
}

/// 0 is 64, above 256 is 256, and a negative limit is refused.
fn limit(requested: i32) -> Result<i32, Status> {
    match requested {
        n if n < 0 => Err(Status::invalid_argument(format!(
            "limit is {n}; it must be 0 or more"
        ))),
        0 => Ok(DEFAULT_LIMIT),
        n => Ok(n.min(MAX_LIMIT)),
    }
}

/// A string field that may be neither empty nor hold U+0000.
fn required(field: &str, value: &str) -> Result<(), Status> {
    if value.is_empty() {
        return Err(Status::invalid_argument(format!("{field} is empty")));
    }
    no_nul(field, value)
}

/// The vector's length must be the column's width; the message names it.
fn width(embedding: &[f32]) -> Result<(), Status> {
    if embedding.len() != VECTOR_WIDTH {
        return Err(Status::invalid_argument(format!(
            "embedding has {} values; memory-db's vector column holds {VECTOR_WIDTH}",
            embedding.len()
        )));
    }
    Ok(())
}

/// Every value finite: pgvector refuses NaN and the infinities, and the
/// refusal must be INVALID_ARGUMENT, never the engine's error.
pub(crate) fn finite(field: &str, values: &[f32]) -> Result<(), Status> {
    match values.iter().position(|v| !v.is_finite()) {
        Some(at) => Err(Status::invalid_argument(format!(
            "{field}[{at}] is {}; every value must be a finite number",
            values[at]
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;

    #[test]
    fn limits() {
        assert_eq!(limit(0).ok(), Some(64));
        assert_eq!(limit(1).ok(), Some(1));
        assert_eq!(limit(256).ok(), Some(256));
        assert_eq!(limit(1000).ok(), Some(256));
        assert_eq!(limit(-1).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    /// `framed_len` is what prost encodes, at every varint step.
    #[test]
    fn framed_len_matches_prost() {
        let id = "yadgar:memory:0192f3c1-8a4e-7c2d-9b11-00000000000a";
        for (version, bytes) in [
            (0u64, 0usize),
            (1, 0),
            (1, 1),
            (127, 127),
            (128, 128),
            (u64::MAX, 16_383),
            (300, 16_384),
            (1, 2_097_151),
            (1, 2_097_152),
        ] {
            let work = EmbeddingWork {
                id: id.into(),
                version,
                content: "x".repeat(bytes),
            };
            let response = ListEmbeddingWorkResponse { work: vec![work] };
            assert_eq!(
                framed_len(id, version, bytes),
                response.encoded_len(),
                "{version} {bytes}"
            );
        }
    }

    fn candidate(bytes: usize) -> Candidate {
        Candidate {
            id: "yadgar:memory:x".into(),
            version: 1,
            bytes,
        }
    }

    #[test]
    fn the_prefix_is_the_longest_that_fits() {
        let one = framed_len("yadgar:memory:x", 1, 10);
        let rows = [candidate(10), candidate(10), candidate(10)];
        assert_eq!(prefix(&rows, 3 * one), (3, None));
        assert_eq!(prefix(&rows, 3 * one - 1), (2, None));
        assert_eq!(prefix(&rows, one), (1, None));
        assert_eq!(prefix(&[], one), (0, None));
    }

    #[test]
    fn a_first_row_too_large_is_cut_to_the_longest_length_that_fits() {
        let budget = 1000;
        let (n, cut) = prefix(&[candidate(5000), candidate(1)], budget);
        assert_eq!(n, 1);
        let max = cut.expect("cut");
        assert!(framed_len("yadgar:memory:x", 1, max) <= budget);
        assert!(framed_len("yadgar:memory:x", 1, max + 1) > budget);
    }

    #[test]
    fn a_cut_never_splits_a_character() {
        let s = "a€€";
        assert_eq!(floor_char_boundary(s, 2), 1);
        assert_eq!(floor_char_boundary(s, 4), 4);
        assert_eq!(floor_char_boundary(s, 99), 7);
    }

    #[test]
    fn widths_and_values() {
        assert!(width(&vec![0.0; VECTOR_WIDTH]).is_ok());
        let err = width(&[0.0; 3]).unwrap_err();
        assert!(err.message().contains("384"), "{}", err.message());
        assert!(finite("embedding", &[0.0, 1.0]).is_ok());
        assert!(finite("embedding", &[0.0, f32::NAN]).is_err());
    }
}
