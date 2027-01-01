//! `UpdateMemory` and `DeleteMemory`: owner-only compare-and-set writes.
//!
//! **THE WRITE REACH IS THE OWNER, WHATEVER THE VISIBILITY.** A PROJECT, TEAM
//! or ORG record is readable by others (the read predicate in `sql.rs`), and
//! writable by its owner alone (plan, Behaviour: "PROJECT is a read arm only.
//! The write reach stays the owner"). So no write builds on `Reach` or
//! `Readable`: each carries arms that reach non-owners. The predicate here is
//! its own, and short:
//!
//! ```text
//! id = $id AND version = $v AND owner_user_id = $user
//!   AND project_id = $scope.project_id AND <LIVE>
//! ```
//!
//! The project axis is `scope.project_id` by EQUALITY, never the read set
//! (`Scope.project_ids`): the read set names projects a caller may read, not
//! the one it writes in. `LIVE` is the read side's own constant, so a deleted
//! or expired row answers a write exactly as a missing one (ADR-1637).
//!
//! **ONE STATEMENT, NO PRE-READ.** PostgreSQL runs at READ COMMITTED here
//! (`txn::Held::begin_write`). A concurrent `UPDATE ... WHERE version = $v` waits
//! for the row lock, then re-checks its `WHERE` against the row the winner
//! committed, so exactly one of N racers at the same version matches. A
//! `SELECT ... FOR UPDATE` first would add nothing but a second place for the
//! predicate to drift.
//!
//! **ONE REFUSAL TEXT** ([`WRITE_REFUSED`]) for a version mismatch, a missing,
//! deleted or expired row, and a row out of write reach, on both RPCs. A
//! caller cannot tell which, and must not: an answer that told them apart
//! would report the existence of a record the caller may not see.
//!
//! **CONTENTION** (ADR-1616) is `crate::sql::retrying`, the one mapping the
//! read path shares: a deadlock (`40P01`) retries the whole transaction, a lock
//! timeout (`55P03`) answers `UNAVAILABLE` at once.

use std::time::Duration;

use prost::Message as _;
use sqlx::types::Json;
use sqlx::Row as _;
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::idem::{self, Claim, ClaimTable, Claimed};

use super::mask::{self, Field, Mask};
use super::{claim_failure, idem_failure, payload, validate, CLAIMS};
use crate::graph_outbox;
use crate::pb::yadgar::common::v1::{Meta, Scope};
use crate::pb::yadgar::memory::v1::*;
use crate::rows::timestamp;
use crate::service::MemoryDb;
use crate::sql::{engine, internal, no_nul, retrying, scope_of, Builder, Failure, LIVE};
use crate::txn;

/// What `UpdateMemory` and `DeleteMemory` answer when the compare-and-set
/// matches no row, whatever the reason. task-db's `UPDATE_REFUSED`, with the
/// noun changed: the advice is conditional on what a re-read shows, because
/// a non-owner who can READ the record gets the same version back and would
/// otherwise retry for ever.
pub const WRITE_REFUSED: &str = "version mismatch, no such memory in this scope, or a memory \
     this caller may not edit. Re-read: if the version has moved, retry with the new one. If \
     the read returns the same version, or returns nothing, retrying will fail identically.";

/// The `rpc` each claim records; a key used for another RPC is refused.
const UPDATE_MEMORY: &str = "UpdateMemory";
const DELETE_MEMORY: &str = "DeleteMemory";

fn refused() -> Failure {
    Failure::Status(Status::failed_precondition(WRITE_REFUSED))
}

/// What both writes check and claim before a connection is taken.
struct Cas<'a> {
    scope: &'a Scope,
    id: &'a str,
    /// `None` when `expect_version` passes `BIGINT`: no row is at it.
    version: Option<i64>,
    claim: Claim<'a>,
    payload: Vec<u8>,
}

impl<'a> Cas<'a> {
    fn new(
        scope: &'a Scope,
        id: &'a str,
        expect_version: u64,
        key: &'a str,
        rpc: &'static str,
        payload: Vec<u8>,
    ) -> Self {
        Cas {
            scope,
            id,
            version: i64::try_from(expect_version).ok(),
            claim: Claim {
                project_id: &scope.project_id,
                user_id: &scope.user_id,
                key,
                rpc,
                caller: None,
            },
            payload,
        }
    }

    /// `WHERE` and the owner-only predicate the module docs state.
    fn push_where(&self, query: &mut Builder, version: i64) {
        query.push(" WHERE id = ");
        query.push_bind(self.id.to_string());
        query.push(" AND version = ");
        query.push_bind(version);
        query.push(" AND owner_user_id = ");
        query.push_bind(self.scope.user_id.clone());
        query.push(" AND project_id = ");
        query.push_bind(self.scope.project_id.clone());
        query.push(" AND ");
        query.push(LIVE);
    }

    /// Take the claim. `Ok(Some(bytes))` is a replay of the stored answer.
    /// A replay's two lock waits end by `deadline` (`claim_within`, ADR-1919
    /// (3)); `ceiling` is [`txn::Held::ceiling`].
    async fn claim(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        deadline: Deadline,
        ceiling: Duration,
    ) -> Result<Option<Vec<u8>>, Failure> {
        let table = ClaimTable::new(CLAIMS).map_err(idem_failure)?;
        match idem::pg::claim_within(tx, &table, &self.claim, &self.payload, || {
            deadline.bound(ceiling)
        })
        .await
        .map_err(claim_failure)?
        {
            Claimed::Fresh => Ok(None),
            Claimed::Replay(original) => Ok(Some(original)),
            Claimed::Differs => Err(Status::invalid_argument(idem::DIFFERENT_REQUEST).into()),
            Claimed::DifferentOperation => {
                Err(Status::invalid_argument(idem::DIFFERENT_OPERATION).into())
            }
        }
    }

    async fn record(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        response: &[u8],
    ) -> Result<(), Failure> {
        let table = ClaimTable::new(CLAIMS).map_err(idem_failure)?;
        idem::pg::record(tx, &table, &self.claim, response)
            .await
            .map_err(idem_failure)
    }
}

fn decode<T: prost::Message + Default>(original: &[u8]) -> Result<T, Failure> {
    T::decode(original).map_err(|e| {
        tracing::error!(error = %e, "memory-db stored a claim it cannot decode");
        Failure::Status(Status::internal("storage error"))
    })
}

impl MemoryDb {
    pub(crate) async fn update(
        &self,
        req: UpdateMemoryRequest,
        deadline: Deadline,
    ) -> Result<UpdateMemoryResponse, Status> {
        let scope = scope_of(&req.scope)?;
        validate::scope_widths(scope)?;
        no_nul("id", &req.id)?;
        let memory = req
            .memory
            .as_ref()
            .ok_or_else(|| Status::invalid_argument("memory is required"))?;
        let key = validate::key(req.idempotency.as_ref())?;
        let mask = mask::of(req.update_mask.as_ref(), memory)?;
        let payload = payload::update(&req.id, req.expect_version, &mask, memory);
        let cas = Cas::new(
            scope,
            &req.id,
            req.expect_version,
            key,
            UPDATE_MEMORY,
            payload,
        );
        retrying(deadline, || self.update_once(&cas, memory, &mask, deadline)).await
    }

    async fn update_once(
        &self,
        cas: &Cas<'_>,
        memory: &Memory,
        mask: &Mask,
        deadline: Deadline,
    ) -> Result<UpdateMemoryResponse, Failure> {
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let ceiling = held.ceiling();
        let mut tx = held.begin_write(deadline).await?;
        // THE CLAIM COMES FIRST, so a replay answers before the CAS below
        // runs against a version the first attempt already moved.
        if let Some(original) = cas.claim(&mut tx, deadline, ceiling).await? {
            tx.rollback().await.map_err(engine)?;
            return decode(&original);
        }
        let Some(version) = cas.version else {
            tx.rollback().await.map_err(engine)?;
            return Err(refused());
        };

        // THE SECOND LOCK WAIT, on the memory row: re-armed from what is left
        // (ADR-1919 (3)). The statements after it wait on nothing another
        // session holds: the outbox key is this row's new version, under this
        // row's lock, and `record` updates the claim row this transaction took.
        txn::Held::relock(&mut tx, deadline, ceiling).await?;
        let mut query = Builder::new("UPDATE memory SET version = version + 1, updated_at = now()");
        query.push(", updated_by = ");
        query.push_bind(cas.scope.user_id.clone());
        // Clearing `is_anchor` clears `anchor_reason`, a masked reason
        // included (`UpdateMemoryRequest.memory`): the column is assigned once.
        let clears_anchor = mask.clears_anchor(memory);
        for field in &mask.fields {
            if !(clears_anchor && *field == Field::AnchorReason) {
                push_set(&mut query, *field, memory, mask);
            }
        }
        if clears_anchor {
            query.push(", anchor_reason = NULL");
        }
        // M18: new content clears the vector, its checkpoint and its model, so
        // the row returns to `ListEmbeddingWork`. No other path touches them
        // (`UpdateMemoryRequest.update_mask`).
        if mask.fields.contains(&Field::Content) {
            query.push(
                ", embedding = NULL, embedding_checkpoint_sha256 = NULL, embedding_model = NULL",
            );
        }
        cas.push_where(&mut query, version);
        query.push(
            " RETURNING id, version, project_id, owner_user_id, team_id, visibility, \
             created_by, updated_by, derived_from, content, tags, \
             (EXTRACT(EPOCH FROM created_at) * 1000000)::BIGINT AS created_us, \
             (EXTRACT(EPOCH FROM updated_at) * 1000000)::BIGINT AS updated_us",
        );
        let Some(row) = query
            .build()
            .fetch_optional(&mut *tx)
            .await
            .map_err(engine)?
        else {
            tx.rollback().await.map_err(engine)?;
            return Err(refused());
        };

        let meta = meta(&row)?;
        // M29: content or tags in the mask is a graph INDEX job, with what
        // is stored at the new version (the other field as it was).
        if mask.fields.contains(&Field::Content) || mask.fields.contains(&Field::Tags) {
            let get = |e: sqlx::Error| Failure::Status(internal(e));
            let content: String = row.try_get("content").map_err(get)?;
            let tags: Json<Vec<String>> = row.try_get("tags").map_err(get)?;
            graph_outbox::index(&mut tx, &meta, &content, &tags.0).await?;
        }
        let response = UpdateMemoryResponse { meta: Some(meta) };
        cas.record(&mut tx, &response.encode_to_vec()).await?;
        tx.commit().await.map_err(engine)?;
        Ok(response)
    }

    pub(crate) async fn delete(
        &self,
        req: DeleteMemoryRequest,
        deadline: Deadline,
    ) -> Result<DeleteMemoryResponse, Status> {
        let scope = scope_of(&req.scope)?;
        validate::scope_widths(scope)?;
        no_nul("id", &req.id)?;
        let key = validate::key(req.idempotency.as_ref())?;
        let payload = payload::delete(&req.id, req.expect_version);
        let cas = Cas::new(
            scope,
            &req.id,
            req.expect_version,
            key,
            DELETE_MEMORY,
            payload,
        );
        retrying(deadline, || self.delete_once(&cas, deadline)).await
    }

    /// Soft (D26): the tombstone is `deleted_at`, and the version moves so
    /// a CAS at the old version cannot touch the row again. The erase is the
    /// tombstone sweep's (M21).
    async fn delete_once(
        &self,
        cas: &Cas<'_>,
        deadline: Deadline,
    ) -> Result<DeleteMemoryResponse, Failure> {
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let ceiling = held.ceiling();
        let mut tx = held.begin_write(deadline).await?;
        if let Some(original) = cas.claim(&mut tx, deadline, ceiling).await? {
            tx.rollback().await.map_err(engine)?;
            return decode(&original);
        }
        let Some(version) = cas.version else {
            tx.rollback().await.map_err(engine)?;
            return Err(refused());
        };

        // THE SECOND LOCK WAIT, as in `update_once`.
        txn::Held::relock(&mut tx, deadline, ceiling).await?;
        let mut query = Builder::new(
            "UPDATE memory SET deleted_at = now(), version = version + 1, updated_at = now()",
        );
        query.push(", updated_by = ");
        query.push_bind(cas.scope.user_id.clone());
        cas.push_where(&mut query, version);
        // M29: the row as stored at the version the delete wrote, for the
        // FORGET row's `meta`. `DeleteMemoryResponse` stays empty.
        query.push(
            " RETURNING id, version, project_id, owner_user_id, team_id, visibility, \
             created_by, updated_by, derived_from, \
             (EXTRACT(EPOCH FROM created_at) * 1000000)::BIGINT AS created_us, \
             (EXTRACT(EPOCH FROM updated_at) * 1000000)::BIGINT AS updated_us, \
             (EXTRACT(EPOCH FROM deleted_at) * 1000000)::BIGINT AS deleted_us",
        );
        let Some(row) = query
            .build()
            .fetch_optional(&mut *tx)
            .await
            .map_err(engine)?
        else {
            tx.rollback().await.map_err(engine)?;
            return Err(refused());
        };
        let deleted_us: i64 = row
            .try_get("deleted_us")
            .map_err(|e| Failure::Status(internal(e)))?;
        let stored = Meta {
            deleted_at: Some(timestamp(deleted_us)),
            ..meta(&row)?
        };
        graph_outbox::forget(&mut tx, &stored).await?;

        let response = DeleteMemoryResponse {};
        cas.record(&mut tx, &response.encode_to_vec()).await?;
        tx.commit().await.map_err(engine)?;
        Ok(response)
    }
}

/// `, <column> = <value>` for one masked field. Values are cloned into the
/// builder, which owns what it binds.
fn push_set(query: &mut Builder, field: Field, memory: &Memory, mask: &Mask) {
    query.push(format!(", {} = ", field.path()));
    match field {
        Field::Content => {
            query.push_bind(memory.content.clone());
        }
        Field::Tags => {
            query.push_bind(Json(memory.tags.clone()));
        }
        Field::SourcePath => {
            query.push_bind(memory.source_path.clone());
        }
        Field::ProvenanceAgent => {
            query.push_bind(memory.provenance_agent.clone());
        }
        Field::IsAnchor => {
            query.push_bind(memory.is_anchor);
        }
        Field::AnchorReason => {
            query.push_bind(memory.anchor_reason.clone());
        }
        Field::Heat => {
            query.push_bind(memory.heat);
        }
        Field::Stability => {
            query.push_bind(memory.stability);
        }
        Field::ValidUntil => match mask.valid_until {
            // The create path's arithmetic: exact to the microsecond, with
            // no date-time crate.
            Some((seconds, micros)) => {
                query.push("TIMESTAMPTZ 'epoch' + ");
                query.push_bind(seconds);
                query.push("::BIGINT * INTERVAL '1 second' + ");
                query.push_bind(micros);
                query.push("::BIGINT * INTERVAL '1 microsecond'");
            }
            None => {
                query.push("NULL");
            }
        },
    }
}

/// The updated row's `Meta`, from the `RETURNING` list. `deleted_at` is
/// `None`: the delete sets it from its own `RETURNING`.
fn meta(row: &sqlx::postgres::PgRow) -> Result<Meta, Failure> {
    let get = |e: sqlx::Error| Failure::Status(internal(e));
    let version: i64 = row.try_get("version").map_err(get)?;
    let derived_from: sqlx::types::Json<Vec<String>> = row.try_get("derived_from").map_err(get)?;
    Ok(Meta {
        id: row.try_get("id").map_err(get)?,
        version: u64::try_from(version)
            .map_err(|_| Failure::Status(Status::internal("storage error")))?,
        project_id: row.try_get("project_id").map_err(get)?,
        owner_user_id: row.try_get("owner_user_id").map_err(get)?,
        team_id: row.try_get("team_id").map_err(get)?,
        visibility: i32::from(row.try_get::<i16, _>("visibility").map_err(get)?),
        created_by: row.try_get("created_by").map_err(get)?,
        updated_by: row.try_get("updated_by").map_err(get)?,
        created_at: Some(timestamp(row.try_get("created_us").map_err(get)?)),
        updated_at: Some(timestamp(row.try_get("updated_us").map_err(get)?)),
        deleted_at: None,
        derived_from: derived_from.0,
    })
}

#[cfg(test)]
mod tests;
