//! The `AdjustHeat` claim sweep (ADR-1720, ADR-1841) and the tombstone sweep
//! (ADR-1719 BGQ5, ADR-1721) of plan M21: the statements and the specs, and
//! nothing else.
//!
//! The loop, the isolation, the error policy, the metrics and the shutdown are
//! the shared `yadgar-sweep` crate's (ADR-1721 BGQ8), on its PostgreSQL arm.
//! This file supplies what the crate cannot know: the two tables and the
//! windows. It holds no loop, no wait and no retry of its own.
//!
//! **THE CLAIM SWEEP.** A `memory_write` row whose `rpc` is `AdjustHeat` and
//! whose `created_at` is older than `retention.claimDays` is deleted, so a
//! retry of that key after the window moves heat again (`memory.proto`,
//! ADR-1722 BGQ11). Claims of every other RPC are kept: `CreateMemory` and
//! `UpdateMemory` keep their replay promise for good.
//!
//! **THE TOMBSTONE SWEEP.** A `memory` row whose `deleted_at` is older than
//! `retention.tombstoneDays` is erased, seeded or not (ADR-1719; seeds OR11 (a)).
//! The erase is final. `deleted_at < cutoff` is never true for a live row, whose
//! `deleted_at` is NULL, and a row whose `valid_until` has passed but that is not
//! deleted stays: an expired memory is hidden from reads, never erased (MO14).
//!
//! **EVERY REPLICA SWEEPS**, with no lease (ADR-1722 BGQ10). Each statement
//! selects its rows `FOR UPDATE SKIP LOCKED`, so a peer's batch skips the rows
//! this one holds, and the two never wait on each other or deadlock on a row.
//! The price is a short batch while a peer holds old rows; the peer deletes
//! them, and if it rolls back the next pass does. A batch still FILLS ITSELF
//! when it can: the crate ends a pass on a short batch (background BC, #1198),
//! and a locked row does not count toward the statement's `LIMIT`, so a batch is
//! short only when fewer than `limit` unlocked old rows exist.
//!
//! **THE ROWS ARE PICKED WITH NO `ORDER BY`**, so a scan stops at the limit
//! instead of sorting every old row. This module has no index on `deleted_at`
//! or on `memory_write (rpc, created_at)`: a pass reads the table, and a batch
//! stops reading at its limit. An index is a migration, which is outside M21's
//! fence; the follow-up is filed with the PR.

use std::future::Future;
use std::time::Duration;

use sqlx::{PgConnection, PgPool};
use tokio::task::JoinHandle;
use yadgar_sweep::pg::{Batch, Cutoff};
use yadgar_sweep::{BatchFuture, SpecError, SweepSpec};

use crate::boot::Retention;

/// The `module` that names the metrics, with the two `kind`s:
/// `yadgar_memorydb_claims_deleted_total`,
/// `yadgar_memorydb_claim_sweep_total{outcome}`,
/// `yadgar_memorydb_claim_sweep_last_success_timestamp_seconds`, and the same
/// three for `tombstone`.
pub const MODULE: &str = "memorydb";
pub const CLAIM: &str = "claim";
pub const TOMBSTONE: &str = "tombstone";

/// The `rpc` the heat write records its claim under, and the only one the claim
/// sweep deletes. The same constant `AdjustHeat` records with.
pub const CLAIM_RPC: &str = crate::heat::ADJUST_HEAT;

/// Rows one batch deletes at most.
pub const BATCH_SIZE: u32 = 1000; // ADR-0569-EXCEPTION(CB): background B1's contract constant, as task-db's.
/// Batches one pass runs at most; the next pass resumes.
pub const BATCH_CAP: u32 = 100; // ADR-0569-EXCEPTION(CB): background B1's contract constant, as task-db's.
/// The wait between the end of one pass and the start of the next.
pub const INTERVAL: Duration = Duration::from_secs(3600); // ADR-0569-EXCEPTION(CB): background B1's contract constant, as task-db's.

/// Up to `$3` claims of the rpc `$1` older than `$2`, locked and skipped past
/// when a peer holds them. `ctid` names the row for the outer `DELETE`.
pub const CLAIM_STATEMENT: &str = "DELETE FROM memory_write WHERE ctid IN (\
     SELECT ctid FROM memory_write WHERE rpc = $1 AND created_at < $2 \
     LIMIT $3 FOR UPDATE SKIP LOCKED)";

/// Up to `$2` soft-deleted rows older than `$1`, locked and skipped past when a
/// peer holds them.
pub const TOMBSTONE_STATEMENT: &str = "DELETE FROM memory WHERE ctid IN (\
     SELECT ctid FROM memory WHERE deleted_at < $1 \
     LIMIT $2 FOR UPDATE SKIP LOCKED)";

/// The claim sweep's spec, with the window from `retention.claimDays`.
pub fn claim_spec(retention_days: u32) -> Result<SweepSpec, SpecError> {
    SweepSpec::new(
        MODULE,
        CLAIM,
        retention_days,
        BATCH_SIZE,
        BATCH_CAP,
        INTERVAL,
    )
}

/// The tombstone sweep's spec, with the window from `retention.tombstoneDays`.
pub fn tombstone_spec(retention_days: u32) -> Result<SweepSpec, SpecError> {
    SweepSpec::new(
        MODULE,
        TOMBSTONE,
        retention_days,
        BATCH_SIZE,
        BATCH_CAP,
        INTERVAL,
    )
}

/// Delete up to `limit` rows in one statement.
///
/// ONE STATEMENT FILLS THE BATCH. `SKIP LOCKED` skips a locked row without
/// counting it toward the `LIMIT`, so the statement returns fewer than `limit`
/// only when fewer than `limit` unlocked old rows exist. A second statement
/// would find none.
async fn erase(
    conn: &mut PgConnection,
    cutoff: &Cutoff,
    limit: u32,
    rpc: Option<&'static str>,
) -> Result<u64, sqlx::Error> {
    let query = match rpc {
        Some(rpc) => sqlx::query(CLAIM_STATEMENT).bind(rpc).bind(cutoff),
        None => sqlx::query(TOMBSTONE_STATEMENT).bind(cutoff),
    };
    Ok(query
        .bind(i64::from(limit))
        .execute(conn)
        .await?
        .rows_affected())
}

/// One batch: delete up to `limit` `AdjustHeat` claims older than the cutoff.
pub struct ClaimBatch;

impl Batch for ClaimBatch {
    fn run<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(erase(conn, cutoff, limit, Some(CLAIM_RPC)))
    }
}

/// One batch: erase up to `limit` rows soft-deleted before the cutoff.
pub struct TombstoneBatch;

impl Batch for TombstoneBatch {
    fn run<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(erase(conn, cutoff, limit, None))
    }
}

/// Hand the claim spec and batch to the crate's loop. Call it after the
/// migrations and the metrics exporter: the first pass starts at once, and the
/// loop ends when `shutdown` completes. A zero window is refused first.
pub fn start_claims<S>(
    pool: PgPool,
    retention_days: u32,
    shutdown: S,
) -> Result<JoinHandle<()>, SpecError>
where
    S: Future<Output = ()> + Send + 'static,
{
    Ok(yadgar_sweep::pg::spawn(
        pool,
        claim_spec(retention_days)?,
        ClaimBatch,
        shutdown,
    ))
}

/// The same for the tombstone sweep.
pub fn start_tombstones<S>(
    pool: PgPool,
    retention_days: u32,
    shutdown: S,
) -> Result<JoinHandle<()>, SpecError>
where
    S: Future<Output = ()> + Send + 'static,
{
    Ok(yadgar_sweep::pg::spawn(
        pool,
        tombstone_spec(retention_days)?,
        TombstoneBatch,
        shutdown,
    ))
}

type Started = Result<Option<JoinHandle<()>>, Box<dyn std::error::Error>>;

fn claims_if_stated(pool: &PgPool, days: Option<u32>) -> Started {
    let Some(days) = days else {
        tracing::warn!(
            chart_key = crate::boot::CLAIM_DAYS_CHART_KEY,
            "no window is stated, so no AdjustHeat claim is pruned. Set the chart value"
        );
        return Ok(None);
    };
    let handle = start_claims(pool.clone(), days, crate::boot::shutdown()?)?;
    tracing::info!(
        retention_claim_days = days,
        "AdjustHeat claim sweep started"
    );
    Ok(Some(handle))
}

fn tombstones_if_stated(pool: &PgPool, days: Option<u32>) -> Started {
    let Some(days) = days else {
        tracing::warn!(
            chart_key = crate::boot::TOMBSTONE_DAYS_CHART_KEY,
            "no window is stated, so no deleted memory is erased. Set the chart value"
        );
        return Ok(None);
    };
    let handle = start_tombstones(pool.clone(), days, crate::boot::shutdown()?)?;
    tracing::info!(retention_tombstone_days = days, "tombstone sweep started");
    Ok(Some(handle))
}

/// Start the sweeps the chart stated a window for, each with its own shutdown
/// signal. A window that is not stated starts nothing and logs one line naming
/// the chart key: nothing is deleted without a window (ADR-1851 step 1).
pub fn start(
    pool: &PgPool,
    retention: &Retention,
) -> Result<Vec<JoinHandle<()>>, Box<dyn std::error::Error>> {
    let started = [
        claims_if_stated(pool, retention.claim_days())?,
        tombstones_if_stated(pool, retention.tombstone_days())?,
    ];
    Ok(started.into_iter().flatten().collect())
}
