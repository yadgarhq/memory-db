//! The pool acquire and the `BEGIN` after it, bounded by the caller and safe to
//! drop (ADR-1019). Ported from task-db's `src/txn.rs` to PostgreSQL.
//!
//! **THE ACQUIRE TAKES THE CALLER'S DEADLINE.** `database.acquireTimeoutSeconds`
//! is a CEILING, not the bound: [`acquire`] waits `min(ceiling, remaining -
//! margin)`, which is [`Deadline::bound`]. A caller with 300 ms left gets
//! `DEADLINE_EXCEEDED` from THIS module, recorded on its own telemetry, instead
//! of being dropped by tonic with nothing said. No floor: a caller's deadline is
//! never raised toward the ceiling.
//!
//! **THE `BEGIN` IS THE STEP A DROP CAN CORRUPT.** sqlx counts a transaction
//! only after `BEGIN`'s answer is read, so a handler future dropped while that
//! answer is pending returns a connection the engine holds inside a
//! transaction sqlx believes is idle. [`Held`] closes the connection instead of
//! returning it when it is dropped in that window. A drop at any other point is
//! already safe: inside the transaction sqlx's own `Drop` queues `ROLLBACK`.

use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::pool::pg::{relock, set_local_lock_timeout, RelockError};

use crate::sql::internal;

/// One connection out of `pool`, waited for no longer than the caller can
/// still use it.
///
/// When the caller's deadline does not bind — none was sent, or more remains
/// than the ceiling — the acquire is sqlx's own, with its own timeout, and a
/// pool that stays full answers `UNAVAILABLE`. Wrapping that case too would
/// race two equal timers and make the status a coin toss.
pub async fn acquire(pool: &PgPool, deadline: Deadline) -> Result<Held, Status> {
    let ceiling = pool.options().get_acquire_timeout();
    let bound = deadline.bound(ceiling);
    let conn = if bound >= ceiling {
        pool.acquire().await.map_err(internal)?
    } else if bound.is_zero() {
        return Err(spent(bound));
    } else {
        match tokio::time::timeout(bound, pool.acquire()).await {
            Ok(conn) => conn.map_err(internal)?,
            Err(_) => return Err(spent(bound)),
        }
    };
    Ok(Held {
        conn,
        armed: false,
        ceiling,
    })
}

fn spent(waited: Duration) -> Status {
    tracing::warn!(
        waited_ms = waited.as_millis() as u64,
        "memory-db pool acquire outlived the caller's deadline"
    );
    Status::deadline_exceeded("the caller's deadline passed before a connection was free")
}

/// A pooled connection that is closed, not returned, if a `BEGIN` it started
/// never answered.
pub struct Held {
    conn: PoolConnection<Postgres>,
    armed: bool,
    /// The pool's acquire timeout: the ceiling of the write session's
    /// `lock_timeout` (see [`Held::begin_write`]).
    ceiling: Duration,
}

impl Held {
    /// `BEGIN` on this connection for a WRITE, at PostgreSQL's default READ
    /// COMMITTED: the isolation `yadgar_store::idem::pg` requires. Armed for
    /// exactly the span in which a drop would leave the engine inside a
    /// transaction sqlx does not know about, and left armed on an error.
    ///
    /// **THE FIRST STATEMENT AFTER `BEGIN` IS `SET LOCAL lock_timeout`**, from
    /// `yadgar_store::pool::pg::set_local_lock_timeout` (yaadgaar #1167). The
    /// wait is what [`Deadline::bound`] allows, min(ceiling, remaining -
    /// margin), with the pool's acquire timeout as THE CEILING: the one
    /// "longest wait for a resource" the chart already bounds
    /// (`database.acquireTimeoutSeconds`, 1..13, below the caller's 14 s
    /// request timeout). It adds no compiled-in default and no chart knob (loop
    /// ruling D7, yaadgaar #729). The store clamps it to 1 ms..2,147,483,647 ms:
    /// zero would DISABLE the timeout. Without it a write blocked on a row lock waits until the
    /// caller's deadline drops the request, and ADR-1616's `55P03` arm
    /// (`UNAVAILABLE`, no retry) is unreachable. `LOCAL` ends with the
    /// transaction, so the pooled connection carries nothing to the next user.
    ///
    /// **THE TIMEOUT IS PER LOCK WAIT, NOT PER TRANSACTION.** PostgreSQL applies
    /// `lock_timeout` to each wait on its own. Update, Delete and AdjustHeat can
    /// wait twice (the claim row, then the memory row), so a write that can
    /// wait again calls [`Held::relock`] before each later locking statement
    /// (ADR-1919 (3), yaadgaar #1501).
    pub async fn begin_write(
        &mut self,
        deadline: Deadline,
    ) -> Result<Transaction<'_, Postgres>, Status> {
        self.armed = true;
        let mut tx = sqlx::Acquire::begin(&mut self.conn)
            .await
            .map_err(internal)?;
        self.armed = false;
        set_local_lock_timeout(&mut tx, deadline.bound(self.ceiling))
            .await
            .map_err(internal)?;
        Ok(tx)
    }

    /// The ceiling [`Held::relock`] needs, read before [`Held::begin_write`]
    /// borrows this connection for the transaction.
    pub fn ceiling(&self) -> Duration {
        self.ceiling
    }

    /// Re-arm `lock_timeout` from what is left of the caller's deadline, before
    /// a second or later statement that can wait on a lock (ADR-1919 (3),
    /// yaadgaar #1501).
    ///
    /// PostgreSQL applies `lock_timeout` to each lock wait on its own, so the
    /// bound [`Held::begin_write`] set covers only the first wait: a second
    /// wait would get the whole bound again, and the two together could pass
    /// the caller's deadline. Re-armed with [`Deadline::bound`] from the
    /// deadline's absolute instant, the waits together end by the deadline
    /// less its margin. `ceiling` is [`Held::ceiling`], as in `begin_write`.
    ///
    /// With no more than the margin left, it answers `DEADLINE_EXCEEDED` and
    /// sends nothing, as [`acquire`] does: the caller is about to give up.
    /// The re-arm is `yadgar_store::pool::pg::relock` (v0.9.8, yaadgaar 1525),
    /// the one `idem::pg::claim_within` uses before a replay's second wait.
    pub async fn relock(
        tx: &mut Transaction<'_, Postgres>,
        deadline: Deadline,
        ceiling: Duration,
    ) -> Result<(), Status> {
        match relock(tx, deadline.bound(ceiling)).await {
            Ok(_) => Ok(()),
            Err(RelockError::Spent) => Err(Status::deadline_exceeded(
                "the caller's deadline passed before the next lock wait",
            )),
            Err(RelockError::Database(e)) => Err(internal(e)),
            Err(other) => {
                tracing::error!(error = %other, "memory-db could not re-arm lock_timeout");
                Err(Status::internal("storage error"))
            }
        }
    }

    /// The connection, for a statement outside any transaction.
    pub fn conn(&mut self) -> &mut PgConnection {
        &mut self.conn
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if self.armed {
            tracing::warn!("memory-db closed a connection whose BEGIN never answered");
            self.conn.close_on_drop();
        }
    }
}
