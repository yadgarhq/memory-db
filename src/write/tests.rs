//! How a `claim_within` error becomes an answer (ADR-1919 (3), yaadgaar 1525).
//!
//! The engine paths (a `55P03` on the replay's `FOR UPDATE` answering
//! `UNAVAILABLE`, ADR-1616) need PostgreSQL and are in `tests/lock_relock.rs`.
//! What needs no engine is here: a spent deadline before the replay's lock wait
//! is the caller's `DEADLINE_EXCEEDED`, answered once and never retried.

use std::cell::Cell;

use tonic::Code;
use yadgar_dial::Deadline;
use yadgar_store::idem::pg::ClaimWithinError;
use yadgar_store::idem::IdemError;

use super::{claim_failure, idem_failure};
use crate::sql::{retrying, Failure};

fn status(failure: Failure) -> tonic::Status {
    match failure {
        Failure::Status(status) => status,
        Failure::Contended(c) => panic!("expected a status, got contention {c:?}"),
    }
}

#[test]
fn a_spent_deadline_before_the_replay_is_deadline_exceeded() {
    let answer = status(claim_failure(ClaimWithinError::DeadlineSpent));
    assert_eq!(answer.code(), Code::DeadlineExceeded, "{answer:?}");
}

#[tokio::test]
async fn a_spent_deadline_is_answered_once_not_retried() {
    let attempts = Cell::new(0u32);
    let result: Result<(), tonic::Status> = retrying(Deadline::none(), || {
        attempts.set(attempts.get() + 1);
        async { Err(claim_failure(ClaimWithinError::DeadlineSpent)) }
    })
    .await;
    let answer = result.expect_err("a spent deadline");
    assert_eq!(answer.code(), Code::DeadlineExceeded, "{answer:?}");
    assert_eq!(attempts.get(), 1);
}

#[test]
fn an_idem_error_maps_as_idem_failure_does() {
    let cases: [fn() -> IdemError; 2] = [
        || IdemError::InvalidTable("Bad-Name".into()),
        || IdemError::Database(sqlx::Error::PoolTimedOut),
    ];
    for make in cases {
        let got = status(claim_failure(ClaimWithinError::Idem(make())));
        let want = status(idem_failure(make()));
        assert_eq!(got.code(), want.code(), "{got:?} vs {want:?}");
        assert_eq!(got.message(), want.message());
    }
}
