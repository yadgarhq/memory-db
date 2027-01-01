//! A READ retries a deadlock. The read helpers run `retrying` around one
//! acquire-and-fetch attempt, and an attempt that fails with a deadlock after
//! the connection was taken is the shape a read has. No engine can be made to
//! deadlock a plain `SELECT`, so the failure is injected as `Failure`.

use std::cell::Cell;
use std::time::Duration;

use tonic::Code;
use yadgar_dial::Deadline;
use yadgar_store::sqlstate::{Contention, DEADLOCK_RETRIES};

use super::{retrying, Failure};

async fn read_that_deadlocks(times: u32) -> (Result<&'static str, tonic::Status>, u32) {
    let attempts = Cell::new(0u32);
    let result = retrying(Deadline::none(), || {
        attempts.set(attempts.get() + 1);
        let n = attempts.get();
        async move {
            if n <= times {
                Err(Failure::Contended(Contention::Deadlock))
            } else {
                Ok("rows")
            }
        }
    })
    .await;
    (result, attempts.get())
}

#[tokio::test]
async fn a_read_retries_a_deadlock_and_then_answers() {
    let (result, attempts) = read_that_deadlocks(DEADLOCK_RETRIES).await;
    assert_eq!(result.expect("the last retry answers"), "rows");
    assert_eq!(attempts, DEADLOCK_RETRIES + 1);
}

#[tokio::test]
async fn a_read_that_keeps_deadlocking_is_unavailable_not_aborted() {
    let (result, attempts) = read_that_deadlocks(u32::MAX).await;
    assert_eq!(result.unwrap_err().code(), Code::Unavailable);
    assert_eq!(attempts, DEADLOCK_RETRIES + 1);
}

/// ADR-1919 (4), yaadgaar #1511: a retry with no more than `DEADLINE_MARGIN`
/// left does not start. The caller is about to give up, so the attempt is
/// answered now, as every other `-db` does (ADR-1021).
#[tokio::test]
async fn a_deadlock_with_40_ms_left_is_not_retried() {
    let attempts = Cell::new(0u32);
    let deadline = Deadline::after(Duration::from_millis(40));
    let result: Result<&'static str, tonic::Status> = retrying(deadline, || {
        attempts.set(attempts.get() + 1);
        async { Err(Failure::Contended(Contention::Deadlock)) }
    })
    .await;
    assert_eq!(result.unwrap_err().code(), Code::Unavailable);
    assert_eq!(attempts.get(), 1, "a retry started inside the margin");
}

/// The gate is the margin, not "never retry under a deadline": with ample time
/// left, a deadlock still retries.
#[tokio::test]
async fn a_deadlock_with_ample_time_left_is_retried() {
    let attempts = Cell::new(0u32);
    let deadline = Deadline::after(Duration::from_secs(30));
    let result = retrying(deadline, || {
        attempts.set(attempts.get() + 1);
        let n = attempts.get();
        async move {
            if n == 1 {
                Err(Failure::Contended(Contention::Deadlock))
            } else {
                Ok("rows")
            }
        }
    })
    .await;
    assert_eq!(result.expect("the retry answers"), "rows");
    assert_eq!(attempts.get(), 2);
}
