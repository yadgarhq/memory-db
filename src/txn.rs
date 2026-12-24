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
    Ok(Held { conn, armed: false })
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
}

impl Held {
    /// `BEGIN` on this connection, at PostgreSQL's default READ COMMITTED: the
    /// isolation `yadgar_store::idem::pg` requires. Armed for exactly the span
    /// in which a drop would leave the engine inside a transaction sqlx does
    /// not know about, and left armed on an error.
    pub async fn begin(&mut self) -> Result<Transaction<'_, Postgres>, Status> {
        self.armed = true;
        let tx = sqlx::Acquire::begin(&mut self.conn)
            .await
            .map_err(internal)?;
        self.armed = false;
        Ok(tx)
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
