//! ADR-1616 on the write path: a deadlock retries the whole transaction up to
//! the store's budget inside the deadline; a lock timeout answers at once.

use std::cell::Cell;
use std::time::Duration;

use tonic::Code;
use yadgar_dial::Deadline;
use yadgar_store::sqlstate::{Contention, DEADLOCK_RETRIES};

use super::{retrying, Failure, WRITE_REFUSED};

async fn run(
    deadline: Deadline,
    fail_with: Contention,
    failures: u32,
) -> (Result<u32, tonic::Status>, u32) {
    let calls = Cell::new(0u32);
    let result = retrying(deadline, || {
        calls.set(calls.get() + 1);
        let n = calls.get();
        async move {
            if n <= failures {
                Err(Failure::Contended(fail_with))
            } else {
                Ok(n)
            }
        }
    })
    .await;
    (result, calls.get())
}

#[tokio::test]
async fn a_deadlock_is_retried_and_then_succeeds() {
    let (result, calls) = run(Deadline::none(), Contention::Deadlock, DEADLOCK_RETRIES).await;
    assert_eq!(
        result.expect("the last retry succeeds"),
        DEADLOCK_RETRIES + 1
    );
    assert_eq!(calls, DEADLOCK_RETRIES + 1);
}

#[tokio::test]
async fn a_deadlock_past_the_budget_is_unavailable() {
    let (result, calls) = run(Deadline::none(), Contention::Deadlock, u32::MAX).await;
    assert_eq!(result.unwrap_err().code(), Code::Unavailable);
    assert_eq!(calls, DEADLOCK_RETRIES + 1, "one try and the budget");
}

#[tokio::test]
async fn a_lock_timeout_is_unavailable_at_once() {
    let (result, calls) = run(Deadline::none(), Contention::LockTimeout, u32::MAX).await;
    assert_eq!(result.unwrap_err().code(), Code::Unavailable);
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn a_spent_deadline_stops_the_retries() {
    let deadline = Deadline::after(Duration::ZERO);
    let (result, calls) = run(deadline, Contention::Deadlock, u32::MAX).await;
    assert_eq!(result.unwrap_err().code(), Code::Unavailable);
    assert_eq!(calls, 1);
}

#[tokio::test]
async fn a_status_is_answered_without_a_retry() {
    let calls = Cell::new(0u32);
    let result: Result<(), _> = retrying(Deadline::none(), || {
        calls.set(calls.get() + 1);
        async { Err(super::refused()) }
    })
    .await;
    let status = result.unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert_eq!(status.message(), WRITE_REFUSED);
    assert_eq!(calls.get(), 1);
}
