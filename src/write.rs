//! `CreateMemory`; `UpdateMemory` and `DeleteMemory` are in [`cas`].
//!
//! One RPC is one transaction (D5), and the D9 claim is taken inside it with
//! `yadgar-store`'s ADR-1620 unit on PostgreSQL (`idem::pg`, MQ9 (a)), so a
//! write and the record that it happened commit together or not at all.
//!
//! **THE GRAPH OUTBOX ROW SHARES THE TRANSACTION** (M29, MO8 (c)): each
//! create, each update of `content` or `tags`, and each delete inserts one
//! after its `memory` statement and before the claim's `record`. Lock order:
//! the claim, the `memory` row, the outbox row, the record
//! ([`crate::graph_outbox`]).

use prost::Message as _;
use sqlx::types::Json;
use sqlx::{Postgres, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::idem::pg::ClaimWithinError;
use yadgar_store::idem::{self, Claim, ClaimTable, Claimed, IdemError};

use crate::graph_outbox;
use crate::pb::yadgar::common::v1::{Meta, Scope};
use crate::pb::yadgar::memory::v1::*;
use crate::rows::timestamp;
use crate::service::MemoryDb;
use crate::sql::{engine, internal, retrying, scope_of, Failure};
use crate::txn;

mod cas;
mod mask;
mod payload;
#[cfg(test)]
mod tests;
pub mod validate;

use validate::Insert;

/// The claim table migration 2 creates.
pub(crate) const CLAIMS: &str = "memory_write";
/// The `rpc` a create's claim records; another RPC reusing the key is refused.
const CREATE_MEMORY: &str = "CreateMemory";

impl MemoryDb {
    pub(crate) async fn create(
        &self,
        req: CreateMemoryRequest,
        deadline: Deadline,
    ) -> Result<CreateMemoryResponse, Status> {
        let scope = scope_of(&req.scope)?;
        let memory = req
            .memory
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("memory is required"))?;
        let key = validate::key(req.idempotency.as_ref())?;
        // VALIDATION RUNS BEFORE THE CLAIM LOOKUP. A same-key retry whose
        // scope changed in between (the caller left the team it names) is
        // therefore refused by the team rule, not replayed.
        let insert = validate::create(scope, memory)?;
        let table = ClaimTable::new(CLAIMS).map_err(idem_error)?;
        let claim = Claim {
            project_id: &scope.project_id,
            user_id: &scope.user_id,
            key,
            rpc: CREATE_MEMORY,
            caller: None,
        };
        // ADR-1616: a deadlock retries the WHOLE transaction. The claim and the
        // row share it, so a rolled-back attempt leaves no claim for the next
        // attempt to see as a replay, and each attempt mints its own id.
        retrying(deadline, || {
            self.create_once(scope, memory, &insert, &table, &claim, deadline)
        })
        .await
    }

    async fn create_once(
        &self,
        scope: &Scope,
        memory: &Memory,
        insert: &Insert,
        table: &ClaimTable,
        claim: &Claim<'_>,
        deadline: Deadline,
    ) -> Result<CreateMemoryResponse, Failure> {
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let ceiling = held.ceiling();
        let mut tx = held.begin_write(deadline).await?;
        // A REPLAY CAN WAIT TWICE: on another session's uncommitted claim, then
        // on the stored row. `claim_within` re-arms `lock_timeout` between the
        // two from what is left (ADR-1919 (3)).
        match idem::pg::claim_within(&mut tx, table, claim, &payload::create(memory), || {
            deadline.bound(ceiling)
        })
        .await
        .map_err(claim_failure)?
        {
            Claimed::Fresh => {}
            Claimed::Replay(original) => {
                tx.rollback().await.map_err(engine)?;
                return Ok(
                    CreateMemoryResponse::decode(original.as_slice()).map_err(|e| {
                        tracing::error!(error = %e, "memory-db stored a claim it cannot decode");
                        Status::internal("storage error")
                    })?,
                );
            }
            Claimed::Differs => {
                return Err(Status::invalid_argument(idem::DIFFERENT_REQUEST).into())
            }
            Claimed::DifferentOperation => {
                return Err(Status::invalid_argument(idem::DIFFERENT_OPERATION).into())
            }
        }

        // UUIDv7: time-ordered, so the keyset on `id` is creation order (D42).
        let id = format!("yadgar:memory:{}", uuid::Uuid::now_v7());
        let created = insert_row(&mut tx, &id, scope, memory, insert).await?;
        let response = CreateMemoryResponse {
            meta: Some(Meta {
                id,
                version: 1,
                project_id: scope.project_id.clone(),
                owner_user_id: scope.user_id.clone(),
                team_id: insert.team_id.clone(),
                visibility: insert.visibility as i32,
                created_by: scope.user_id.clone(),
                updated_by: scope.user_id.clone(),
                created_at: Some(timestamp(created)),
                updated_at: Some(timestamp(created)),
                deleted_at: None,
                derived_from: insert.derived_from.clone(),
            }),
        };
        // The graph outbox row, in this transaction (M29): after the row,
        // before the claim's record (the lock order in `crate::graph_outbox`).
        if let Some(meta) = &response.meta {
            graph_outbox::index(&mut tx, meta, &memory.content, &memory.tags).await?;
        }
        idem::pg::record(&mut tx, table, claim, &response.encode_to_vec())
            .await
            .map_err(idem_failure)?;
        tx.commit().await.map_err(engine)?;
        Ok(response)
    }
}

/// The row, with what memory-db assigns: version 1, the owner and author from
/// `Scope`, heat 1.0 and stability 0.0. Returns `created_at` in microseconds.
async fn insert_row(
    tx: &mut Transaction<'_, Postgres>,
    id: &str,
    scope: &Scope,
    memory: &Memory,
    insert: &Insert,
) -> Result<i64, Failure> {
    let (until_s, until_us) = match insert.valid_until {
        Some((s, us)) => (Some(s), Some(us)),
        None => (None, None),
    };
    sqlx::query_scalar(
        "INSERT INTO memory (id, version, project_id, owner_user_id, team_id, visibility,
                             created_by, updated_by, created_at, updated_at, content, tags,
                             derived_from, source_path, provenance_agent, heat, stability, is_anchor,
                             anchor_reason, valid_until)
         VALUES ($1, 1, $2, $3, $4, $5, $3, $3, now(), now(), $6, $7, $14, $8, $9, 1.0, 0.0, $10,
                 $11, TIMESTAMPTZ 'epoch' + $12::BIGINT * INTERVAL '1 second'
                                          + $13::BIGINT * INTERVAL '1 microsecond')
         RETURNING (EXTRACT(EPOCH FROM created_at) * 1000000)::BIGINT",
    )
    .bind(id)
    .bind(&scope.project_id)
    .bind(&scope.user_id)
    .bind(&insert.team_id)
    .bind(insert.visibility as i16)
    .bind(&memory.content)
    .bind(Json(&memory.tags))
    .bind(&memory.source_path)
    .bind(&memory.provenance_agent)
    .bind(memory.is_anchor)
    .bind(&memory.anchor_reason)
    .bind(until_s)
    .bind(until_us)
    .bind(Json(&insert.derived_from))
    .fetch_one(&mut **tx)
    .await
    .map_err(engine)
}

/// An idempotency-unit error as a [`Failure`]: an engine error is classified
/// under ADR-1616, anything else is a status.
pub(crate) fn idem_failure(e: IdemError) -> Failure {
    match e {
        IdemError::Database(e) => engine(e),
        other => Failure::Status(idem_error(other)),
    }
}

/// A `claim_within` error as a [`Failure`] (ADR-1919 (3), yaadgaar 1525).
///
/// A deadline spent before the replay's second lock wait is the caller's
/// `DEADLINE_EXCEEDED`, as a status so it is never retried. An idempotency-unit
/// error maps as [`idem_failure`] maps it, so a `55P03` on the replay's
/// `FOR UPDATE` is classified under ADR-1616 (`UNAVAILABLE`, no retry).
pub(crate) fn claim_failure(e: ClaimWithinError) -> Failure {
    match e {
        ClaimWithinError::DeadlineSpent => Failure::Status(Status::deadline_exceeded(
            "the caller's deadline passed before the wait on the stored claim",
        )),
        ClaimWithinError::Idem(e) => idem_failure(e),
        other => {
            tracing::error!(error = %other, "memory-db met an unknown claim error");
            Failure::Status(Status::internal("storage error"))
        }
    }
}

fn idem_error(e: IdemError) -> Status {
    match e {
        IdemError::Database(e) => internal(e),
        IdemError::InvalidTable(name) => {
            tracing::error!(table = %name, "memory-db names an invalid claim table");
            Status::internal("storage error")
        }
    }
}
