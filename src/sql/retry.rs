//! ADR-1616 in one place, for the read path and the write path alike.
//!
//! A deadlock (`40P01`) retries the whole attempt up to
//! `yadgar_store::sqlstate::DEADLOCK_RETRIES` times inside the caller's
//! deadline, then answers `UNAVAILABLE`. A lock timeout (`55P03`) answers
//! `UNAVAILABLE` at once. `yadgar_store::sqlstate::classify` decides which, so
//! every `-db` agrees.

use std::future::Future;

use sqlx::postgres::PgRow;
use tonic::Status;
use yadgar_dial::{Deadline, DEADLINE_MARGIN};
use yadgar_store::sqlstate::{self, Contention};

use super::{internal, Builder};
use crate::txn;

/// Why one attempt failed: a status to answer, or contention to classify.
pub(crate) enum Failure {
    Status(Status),
    Contended(Contention),
}

impl From<Status> for Failure {
    fn from(status: Status) -> Self {
        Failure::Status(status)
    }
}

/// An engine error, classified under ADR-1616 before it becomes a status.
pub(crate) fn engine(e: sqlx::Error) -> Failure {
    match sqlstate::classify(&e) {
        Some(contention) => {
            tracing::warn!(error = %e, ?contention, "memory-db met lock contention");
            Failure::Contended(contention)
        }
        None => Failure::Status(internal(e)),
    }
}

/// Run `attempt` until it answers, retrying a deadlock as ADR-1616 says.
pub(crate) async fn retrying<T, F, Fut>(deadline: Deadline, mut attempt: F) -> Result<T, Status>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Failure>>,
{
    let mut retries = 0;
    loop {
        match attempt().await {
            Ok(answer) => return Ok(answer),
            Err(Failure::Status(status)) => return Err(status),
            Err(Failure::Contended(contention)) => {
                // ADR-1919 (4): with no more than the margin left, the caller
                // is about to give up, so no retry starts (ADR-1021).
                let spent = deadline
                    .remaining()
                    .is_some_and(|left| left <= DEADLINE_MARGIN);
                if retries < contention.retries() && !spent {
                    retries += 1;
                    continue;
                }
                return Err(super::contention(contention));
            }
        }
    }
}

/// One read statement, on a connection of its own for each attempt. `make`
/// builds the statement afresh, because a `QueryBuilder` hands its arguments
/// over once.
pub(crate) async fn fetch_all(
    pool: &sqlx::PgPool,
    deadline: Deadline,
    make: impl Fn() -> Builder,
) -> Result<Vec<PgRow>, Status> {
    retrying(deadline, || async {
        let mut query = make();
        let mut held = txn::acquire(pool, deadline).await?;
        query.build().fetch_all(held.conn()).await.map_err(engine)
    })
    .await
}

/// [`fetch_all`] for a statement that answers at most one row.
pub(crate) async fn fetch_optional(
    pool: &sqlx::PgPool,
    deadline: Deadline,
    make: impl Fn() -> Builder,
) -> Result<Option<PgRow>, Status> {
    retrying(deadline, || async {
        let mut query = make();
        let mut held = txn::acquire(pool, deadline).await?;
        query
            .build()
            .fetch_optional(held.conn())
            .await
            .map_err(engine)
    })
    .await
}

#[cfg(test)]
mod tests;
