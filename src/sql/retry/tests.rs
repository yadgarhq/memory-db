//! A READ retries a deadlock. The read helpers run `retrying` around one
//! acquire-and-fetch attempt, and an attempt that fails with a deadlock after
//! the connection was taken is the shape a read has. No engine can be made to
//! deadlock a plain `SELECT`, so the failure is injected as `Failure`.

use std::cell::Cell;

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
