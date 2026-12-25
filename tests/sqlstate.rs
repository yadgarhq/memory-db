//! ADR-1616 against REAL engine errors: the status each PostgreSQL condition
//! becomes. `yadgar_store::sqlstate::classify` downcasts to sqlx's
//! `PgDatabaseError`, which only an engine can produce, so these tests make
//! the engine raise 55P03, 40P01 and 40001 and pass the error to `internal`.

mod support;

use sqlx::{Connection, PgConnection};
use support::World;
use tonic::Code;
use yadgar_memory_db::sql::internal;

fn code_of(e: &sqlx::Error) -> String {
    e.as_database_error()
        .and_then(|d| d.code().map(|c| c.to_string()))
        .expect("an engine error with a SQLSTATE")
}

async fn conn(name: &str) -> (World, PgConnection) {
    let world = World::fresh(name).await;
    let dsn = format!("{}/{name}", support::base_dsn());
    let mut c = PgConnection::connect(&dsn).await.expect("connect");
    sqlx::raw_sql(
        "CREATE TABLE lock_t (id int PRIMARY KEY, v int); INSERT INTO lock_t VALUES (1, 0), (2, 0)",
    )
    .execute(&mut c)
    .await
    .expect("fixture table");
    (world, c)
}

#[tokio::test]
async fn a_lock_timeout_55p03_is_unavailable_never_aborted() {
    let (_world, mut a) = conn("memory_db_sqlstate_55p03").await;
    let dsn = format!("{}/memory_db_sqlstate_55p03", support::base_dsn());
    let mut b = PgConnection::connect(&dsn).await.expect("connect");
    let mut ta = a.begin().await.expect("begin");
    sqlx::query("SELECT * FROM lock_t WHERE id = 1 FOR UPDATE")
        .execute(&mut *ta)
        .await
        .expect("lock");
    let err = sqlx::query("SELECT * FROM lock_t WHERE id = 1 FOR UPDATE NOWAIT")
        .execute(&mut b)
        .await
        .expect_err("the row is locked");
    assert_eq!(code_of(&err), "55P03");
    assert_eq!(internal(err).code(), Code::Unavailable);
}

#[tokio::test]
async fn a_deadlock_40p01_is_unavailable_never_aborted() {
    let (_world, mut a) = conn("memory_db_sqlstate_40p01").await;
    let dsn = format!("{}/memory_db_sqlstate_40p01", support::base_dsn());
    let mut b = PgConnection::connect(&dsn).await.expect("connect");
    let mut ta = a.begin().await.expect("begin a");
    let mut tb = b.begin().await.expect("begin b");
    sqlx::query("UPDATE lock_t SET v = 1 WHERE id = 1")
        .execute(&mut *ta)
        .await
        .expect("a locks 1");
    sqlx::query("UPDATE lock_t SET v = 1 WHERE id = 2")
        .execute(&mut *tb)
        .await
        .expect("b locks 2");
    // Each now wants the other's row; the engine kills one after deadlock_timeout.
    let (ra, rb) = tokio::join!(
        sqlx::query("UPDATE lock_t SET v = 2 WHERE id = 2").execute(&mut *ta),
        sqlx::query("UPDATE lock_t SET v = 2 WHERE id = 1").execute(&mut *tb),
    );
    let err = ra
        .err()
        .or(rb.err())
        .expect("one of the two is the deadlock victim");
    assert_eq!(code_of(&err), "40P01");
    assert_eq!(internal(err).code(), Code::Unavailable);
}

/// `classify` rules on 40P01 and 55P03 only and answers `None` for 40001
/// (store v0.9.0), so the serialisation failure keeps the status it had.
#[tokio::test]
async fn a_serialisation_failure_40001_keeps_its_status() {
    let (_world, mut a) = conn("memory_db_sqlstate_40001").await;
    let dsn = format!("{}/memory_db_sqlstate_40001", support::base_dsn());
    let mut b = PgConnection::connect(&dsn).await.expect("connect");
    sqlx::query("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .execute(&mut a)
        .await
        .expect("begin");
    sqlx::query("SELECT v FROM lock_t WHERE id = 1")
        .execute(&mut a)
        .await
        .expect("snapshot");
    sqlx::query("UPDATE lock_t SET v = 9 WHERE id = 1")
        .execute(&mut b)
        .await
        .expect("concurrent commit");
    let err = sqlx::query("UPDATE lock_t SET v = 5 WHERE id = 1")
        .execute(&mut a)
        .await
        .expect_err("the snapshot is stale");
    assert_eq!(code_of(&err), "40001");
    assert_eq!(internal(err).code(), Code::Aborted);
}
