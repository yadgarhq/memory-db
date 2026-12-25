//! ADR-1616's 55P03 arm, reached by a REAL lock wait. Another session holds
//! the row (`SELECT ... FOR UPDATE` in an open transaction); a write that
//! carries a short caller deadline must answer `UNAVAILABLE` from memory-db,
//! because the engine's `lock_timeout` fired, and not be dropped by the
//! deadline with nothing said. The SQLSTATE is read from the one place it is
//! observable: the `LockTimeout` that `sqlstate::classify` logs.
//!
//! The service is called directly, so tonic's own deadline enforcement is not
//! in play: the outer `tokio::time::timeout` stands in for it. A write with no
//! `lock_timeout` waits on the held row until that outer timer drops it.

mod support;

use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use support::memory::*;
use support::World;
use tonic::{Code, Request, Status};
use tracing_subscriber::fmt::MakeWriter;
use yadgar_memory_db::pb::yadgar::common::v1::Idempotency;
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;

/// The caller's whole budget. Long enough that the answer, which comes
/// `DEADLINE_MARGIN` early, is far from scheduling noise on both sides.
const CALLER: Duration = Duration::from_secs(3);
/// What the outer timer allows: the stand-in for tonic dropping the handler.
const DROPPED_AT: Duration = Duration::from_secs(6);

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log lock").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

fn timed<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(CALLER);
    request
}

/// Another session holding `id`'s row, until the returned connection drops.
async fn hold_row(name: &str, id: &str) -> PgConnection {
    let dsn = format!("{}/{name}", support::base_dsn());
    let mut holder = PgConnection::connect(&dsn).await.expect("connect");
    sqlx::raw_sql("BEGIN")
        .execute(&mut holder)
        .await
        .expect("begin");
    sqlx::query("SELECT 1 FROM memory WHERE id = $1 FOR UPDATE")
        .bind(id)
        .execute(&mut holder)
        .await
        .expect("lock the row");
    holder
}

/// Run `call` under the caller's deadline against a held row, and assert the
/// answer is UNAVAILABLE, from the engine's 55P03, inside the deadline.
async fn answers_unavailable_from_a_lock_timeout<T>(
    rpc: &str,
    call: impl std::future::Future<Output = Result<T, Status>>,
) {
    let logs = Captured::default();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .finish(),
    );
    let started = Instant::now();
    let answered = tokio::time::timeout(DROPPED_AT, call)
        .await
        .unwrap_or_else(|_| panic!("{rpc}: waited on the row lock until it was dropped"));
    let took = started.elapsed();
    let status = answered
        .err()
        .unwrap_or_else(|| panic!("{rpc}: wrote past a held row"));
    assert_eq!(status.code(), Code::Unavailable, "{rpc}: {status:?}");
    assert!(took < CALLER, "{rpc} answered after its deadline: {took:?}");
    assert!(
        took > CALLER / 2,
        "{rpc} answered before it could have waited: {took:?}"
    );
    let log = String::from_utf8(logs.0.lock().expect("log lock").clone()).expect("utf8");
    assert!(
        log.contains("canceling statement due to lock timeout") && log.contains("LockTimeout"),
        "{rpc}: the answer was not a classified 55P03: {log}"
    );
}

#[tokio::test]
async fn update_memory_on_a_held_row_is_unavailable_inside_the_deadline() {
    let name = "memory_db_lock_timeout_update";
    let world = World::fresh(name).await;
    let id = world.created(&s1(), c1()).await;
    let _holder = hold_row(name, &id).await;
    answers_unavailable_from_a_lock_timeout(
        "UpdateMemory",
        world.db.update_memory(timed(UpdateMemoryRequest {
            idempotency: Some(Idempotency { key: "u1".into() }),
            scope: Some(s1()),
            id: id.clone(),
            expect_version: 1,
            memory: Some(Memory {
                content: "changed".into(),
                ..Default::default()
            }),
            update_mask: Some(prost_types::FieldMask {
                paths: vec!["content".into()],
            }),
        })),
    )
    .await;
}

#[tokio::test]
async fn delete_memory_on_a_held_row_is_unavailable_inside_the_deadline() {
    let name = "memory_db_lock_timeout_delete";
    let world = World::fresh(name).await;
    let id = world.created(&s1(), c1()).await;
    let _holder = hold_row(name, &id).await;
    answers_unavailable_from_a_lock_timeout(
        "DeleteMemory",
        world.db.delete_memory(timed(DeleteMemoryRequest {
            idempotency: Some(Idempotency { key: "d1".into() }),
            scope: Some(s1()),
            id: id.clone(),
            expect_version: 1,
        })),
    )
    .await;
}

#[tokio::test]
async fn adjust_heat_on_a_held_row_is_unavailable_inside_the_deadline() {
    let name = "memory_db_lock_timeout_adjust";
    let world = World::fresh(name).await;
    let id = world.created(&s1(), c1()).await;
    let _holder = hold_row(name, &id).await;
    answers_unavailable_from_a_lock_timeout(
        "AdjustHeat",
        world.db.adjust_heat(timed(AdjustHeatRequest {
            idempotency: Some(Idempotency { key: "a1".into() }),
            scope: Some(s1()),
            id: id.clone(),
            decay: 1.0,
            delta: 1.0,
        })),
    )
    .await;
}

#[tokio::test]
async fn create_memory_replay_on_a_held_claim_is_unavailable_inside_the_deadline() {
    let name = "memory_db_lock_timeout_create";
    let world = World::fresh(name).await;
    world
        .create_keyed(&s1(), c1(), "k1")
        .await
        .expect("the first create");
    // A second session holds the claim row the replay must read under lock.
    let dsn = format!("{}/{name}", support::base_dsn());
    let mut holder = PgConnection::connect(&dsn).await.expect("connect");
    sqlx::raw_sql("BEGIN")
        .execute(&mut holder)
        .await
        .expect("begin");
    sqlx::query("SELECT 1 FROM memory_write WHERE idem_key = 'k1' FOR UPDATE")
        .execute(&mut holder)
        .await
        .expect("lock the claim");
    answers_unavailable_from_a_lock_timeout(
        "CreateMemory (replay)",
        world.db.create_memory(timed(CreateMemoryRequest {
            idempotency: Some(Idempotency { key: "k1".into() }),
            scope: Some(s1()),
            memory: Some(c1()),
        })),
    )
    .await;
}
