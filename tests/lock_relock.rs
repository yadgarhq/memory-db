//! ADR-1919 (3), yaadgaar #1501: the caller's deadline bounds the WHOLE write
//! transaction, not each lock wait on its own.
//!
//! PostgreSQL applies `lock_timeout` to each lock wait separately. Update,
//! Delete and AdjustHeat wait twice: on the claim row (the idempotency key),
//! then on the memory row. Here two other sessions hold those two rows, each
//! for less than the caller's deadline but together for longer. The write must
//! still answer by the caller's deadline: `Held::relock` re-arms
//! `lock_timeout` from what is left before the second wait, so the second wait
//! ends in a `55P03` (`UNAVAILABLE`, ADR-1616) just inside the deadline. With
//! the timeout armed once, the second wait runs on the FIRST wait's budget and
//! the write answers after the caller has gone.
//!
//! A KEYED REPLAY CAN ALSO WAIT TWICE INSIDE THE CLAIM (yaadgaar #1525,
//! store v0.9.8): the claim's INSERT waits on another session's uncommitted
//! insert of the key, and once that commits, the replay's `SELECT ... FOR
//! UPDATE` waits on whoever holds the stored row. `idem::pg::claim_within`
//! re-arms `lock_timeout` between the two, so the second wait also ends just
//! inside the deadline. The `*_replay_*` tests below run that timeline for
//! each call site: CreateMemory, UpdateMemory (DeleteMemory shares its
//! `Cas::claim`) and AdjustHeat.
//!
//! The service is called directly, so tonic's own deadline enforcement is not
//! in play: the outer `tokio::time::timeout` stands in for it.

mod support;

use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection};
use support::memory::*;
use support::World;
use tonic::{Code, Request, Status};
use yadgar_memory_db::pb::yadgar::common::v1::Idempotency;
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;

/// The caller's whole budget.
const CALLER: Duration = Duration::from_secs(3);
/// When the claim-row holder lets go: after it, the write has 1 s left.
const CLAIM_RELEASED: Duration = Duration::from_secs(2);
/// When the memory-row holder takes the row: before the write reaches it.
const ROW_TAKEN: Duration = Duration::from_millis(1500);
/// When the memory-row holder lets go: 1 s past the caller's deadline. Each
/// holder holds for less than [`CALLER`] (2 s and 2.5 s); together, 4 s.
const ROW_RELEASED: Duration = Duration::from_secs(4);
/// What the outer timer allows: the stand-in for tonic dropping the handler.
const DROPPED_AT: Duration = Duration::from_secs(8);

fn timed<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(CALLER);
    request
}

async fn session(name: &str) -> PgConnection {
    let dsn = format!("{}/{name}", support::base_dsn());
    let mut conn = PgConnection::connect(&dsn).await.expect("connect");
    sqlx::raw_sql("BEGIN")
        .execute(&mut conn)
        .await
        .expect("begin");
    conn
}

/// Another session holding S1's claim row for `key` (an uncommitted insert of
/// the same primary key) until `CLAIM_RELEASED` after `start`, then rolling
/// back, so the write's claim is FRESH and goes on to its second lock.
async fn hold_claim(
    name: &'static str,
    key: &'static str,
    start: Instant,
) -> tokio::task::JoinHandle<()> {
    let (ready_tx, ready) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        let mut holder = session(name).await;
        sqlx::query(
            "INSERT INTO memory_write (project_id, user_id, idem_key, rpc, response) \
             VALUES ($1, $2, $3, 'held', ''::bytea)",
        )
        .bind(P_A)
        .bind(U1)
        .bind(key)
        .execute(&mut holder)
        .await
        .expect("hold the claim row");
        ready_tx.send(()).expect("ready");
        tokio::time::sleep_until((start + CLAIM_RELEASED).into()).await;
        sqlx::raw_sql("ROLLBACK")
            .execute(&mut holder)
            .await
            .expect("release the claim row");
    });
    ready.await.expect("claim held");
    handle
}

/// Another session taking `id`'s memory row at `ROW_TAKEN` after `start` and
/// holding it until `ROW_RELEASED`.
fn hold_row(name: &'static str, id: String, start: Instant) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut holder = session(name).await;
        tokio::time::sleep_until((start + ROW_TAKEN).into()).await;
        sqlx::query("SELECT 1 FROM memory WHERE id = $1 FOR UPDATE")
            .bind(&id)
            .execute(&mut holder)
            .await
            .expect("lock the row");
        tokio::time::sleep_until((start + ROW_RELEASED).into()).await;
        sqlx::raw_sql("ROLLBACK")
            .execute(&mut holder)
            .await
            .expect("release the row");
    })
}

/// Another session holding an uncommitted insert of S1's claim row for `key`
/// (recorded by `rpc`) until `CLAIM_RELEASED` after `start`, then COMMITTING
/// it and at once taking the committed row `FOR UPDATE` in a new transaction,
/// held until `ROW_RELEASED`. The write's claim INSERT waits on the first
/// transaction; its replay's `FOR UPDATE` then waits on the second.
///
/// `COMMIT`, `BEGIN` and the locking read go in ONE simple-query message, so
/// the server takes the row lock straight after the commit, before the write's
/// client has read its INSERT's answer and sent the re-arm and the replay. The
/// new transaction stays open after the message. The lock is lock-only (no
/// update), so the write's INSERT does not wait on it: the two waits stay two.
async fn insert_then_hold_claim(
    name: &'static str,
    key: &'static str,
    rpc: &'static str,
    start: Instant,
) -> tokio::task::JoinHandle<()> {
    let (ready_tx, ready) = tokio::sync::oneshot::channel();
    let handle = tokio::spawn(async move {
        let mut holder = session(name).await;
        sqlx::query(
            "INSERT INTO memory_write (project_id, user_id, idem_key, rpc, response) \
             VALUES ($1, $2, $3, $4, ''::bytea)",
        )
        .bind(P_A)
        .bind(U1)
        .bind(key)
        .bind(rpc)
        .execute(&mut holder)
        .await
        .expect("hold an uncommitted claim insert");
        ready_tx.send(()).expect("ready");
        tokio::time::sleep_until((start + CLAIM_RELEASED).into()).await;
        // AUDIT: every value is a constant of this test, with no quote in it.
        let commit_and_lock = format!(
            "COMMIT; BEGIN; SELECT 1 FROM memory_write \
             WHERE project_id = '{P_A}' AND user_id = '{U1}' AND idem_key = '{key}' FOR UPDATE"
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(commit_and_lock))
            .execute(&mut holder)
            .await
            .expect("commit the claim and take its row");
        tokio::time::sleep_until((start + ROW_RELEASED).into()).await;
        sqlx::raw_sql("ROLLBACK")
            .execute(&mut holder)
            .await
            .expect("release the claim row");
    });
    ready.await.expect("claim insert held");
    handle
}

/// Run `call` against the two holders and assert it answered by the caller's
/// deadline, after the first holder let go, with the engine's lock timeout.
async fn answers_by_the_deadline<T: std::fmt::Debug>(
    rpc: &str,
    start: Instant,
    call: impl std::future::Future<Output = Result<T, Status>>,
) {
    // The caller's deadline starts when the handler first runs: here.
    let called = Instant::now();
    let answered = tokio::time::timeout(DROPPED_AT, call)
        .await
        .unwrap_or_else(|_| panic!("{rpc}: waited on the locks until it was dropped"));
    let took = called.elapsed();
    assert!(
        took < CALLER,
        "{rpc} answered {took:?} after the call, past the caller's {CALLER:?} deadline: {answered:?}"
    );
    let since_start = start.elapsed();
    assert!(
        since_start > CLAIM_RELEASED,
        "{rpc} answered before the claim holder let go, so it never waited twice: {since_start:?}"
    );
    let status = answered.expect_err("a write past a held row");
    assert_eq!(status.code(), Code::Unavailable, "{rpc}: {status:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_memory_waiting_on_two_locks_answers_by_the_deadline() {
    const NAME: &str = "memory_db_relock_update";
    let world = World::fresh(NAME).await;
    let id = world.created(&s1(), c1()).await;
    let start = Instant::now();
    let claim = hold_claim(NAME, "u-relock", start).await;
    let row = hold_row(NAME, id.clone(), start);
    answers_by_the_deadline(
        "UpdateMemory",
        start,
        world.db.update_memory(timed(UpdateMemoryRequest {
            idempotency: Some(Idempotency {
                key: "u-relock".into(),
            }),
            scope: Some(s1()),
            id,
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
    claim.await.expect("claim holder");
    row.await.expect("row holder");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_memory_waiting_on_two_locks_answers_by_the_deadline() {
    const NAME: &str = "memory_db_relock_delete";
    let world = World::fresh(NAME).await;
    let id = world.created(&s1(), c1()).await;
    let start = Instant::now();
    let claim = hold_claim(NAME, "d-relock", start).await;
    let row = hold_row(NAME, id.clone(), start);
    answers_by_the_deadline(
        "DeleteMemory",
        start,
        world.db.delete_memory(timed(DeleteMemoryRequest {
            idempotency: Some(Idempotency {
                key: "d-relock".into(),
            }),
            scope: Some(s1()),
            id,
            expect_version: 1,
        })),
    )
    .await;
    claim.await.expect("claim holder");
    row.await.expect("row holder");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adjust_heat_waiting_on_two_locks_answers_by_the_deadline() {
    const NAME: &str = "memory_db_relock_adjust";
    let world = World::fresh(NAME).await;
    let id = world.created(&s1(), c1()).await;
    let start = Instant::now();
    let claim = hold_claim(NAME, "a-relock", start).await;
    let row = hold_row(NAME, id.clone(), start);
    answers_by_the_deadline(
        "AdjustHeat",
        start,
        world.db.adjust_heat(timed(AdjustHeatRequest {
            idempotency: Some(Idempotency {
                key: "a-relock".into(),
            }),
            scope: Some(s1()),
            id,
            decay: 1.0,
            delta: 1.0,
        })),
    )
    .await;
    claim.await.expect("claim holder");
    row.await.expect("row holder");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_memory_replay_waiting_on_two_locks_answers_by_the_deadline() {
    const NAME: &str = "memory_db_relock_claim_create";
    let world = World::fresh(NAME).await;
    let start = Instant::now();
    let holder = insert_then_hold_claim(NAME, "c-claim", "CreateMemory", start).await;
    answers_by_the_deadline(
        "CreateMemory",
        start,
        world.db.create_memory(timed(CreateMemoryRequest {
            idempotency: Some(Idempotency {
                key: "c-claim".into(),
            }),
            scope: Some(s1()),
            memory: Some(c1()),
        })),
    )
    .await;
    holder.await.expect("claim holder");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_memory_replay_waiting_on_two_locks_answers_by_the_deadline() {
    const NAME: &str = "memory_db_relock_claim_update";
    let world = World::fresh(NAME).await;
    let id = world.created(&s1(), c1()).await;
    let start = Instant::now();
    let holder = insert_then_hold_claim(NAME, "u-claim", "UpdateMemory", start).await;
    answers_by_the_deadline(
        "UpdateMemory",
        start,
        world.db.update_memory(timed(UpdateMemoryRequest {
            idempotency: Some(Idempotency {
                key: "u-claim".into(),
            }),
            scope: Some(s1()),
            id,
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
    holder.await.expect("claim holder");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adjust_heat_replay_waiting_on_two_locks_answers_by_the_deadline() {
    const NAME: &str = "memory_db_relock_claim_adjust";
    let world = World::fresh(NAME).await;
    let id = world.created(&s1(), c1()).await;
    let start = Instant::now();
    let holder = insert_then_hold_claim(NAME, "a-claim", "AdjustHeat", start).await;
    answers_by_the_deadline(
        "AdjustHeat",
        start,
        world.db.adjust_heat(timed(AdjustHeatRequest {
            idempotency: Some(Idempotency {
                key: "a-claim".into(),
            }),
            scope: Some(s1()),
            id,
            decay: 1.0,
            delta: 1.0,
        })),
    )
    .await;
    holder.await.expect("claim holder");
}
