//! Two replicas sweep at once, with no lease (plan M21, ADR-1722 BGQ10):
//! "Given two memory-db replicas running both sweeps at once over the same
//! rows, then each row is deleted once and neither replica logs an error."

mod support;

use std::io::Write;
use std::sync::{Arc, Mutex};

use sqlx::postgres::PgConnectOptions;
use sqlx::ConnectOptions;
use support::World;
use tokio::sync::Barrier;
use yadgar_memory_db::sweep::{self, ClaimBatch, TombstoneBatch};
use yadgar_sweep::pg::run_pass;
use yadgar_sweep::Outcome;

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// A second replica's pool onto the same database, as another pod's would be.
async fn replica_pool(db: &str) -> sqlx::PgPool {
    let options: PgConnectOptions = format!("{}/{db}", support::base_dsn())
        .parse::<PgConnectOptions>()
        .expect("dsn")
        .disable_statement_logging();
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .expect("pool")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_replicas_delete_each_row_once_and_log_no_error() {
    let log = Captured::default();
    tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_max_level(tracing::Level::TRACE)
        .try_init()
        .expect("one subscriber in this binary");

    let db = "memory_db_sweep_race";
    let world = World::fresh(db).await;
    let a = replica_pool(db).await;
    let b = replica_pool(db).await;
    let claims = sweep::claim_spec(30).expect("spec");
    let tombs = sweep::tombstone_spec(30).expect("spec");

    for round in 0..4 {
        sqlx::query(
            "INSERT INTO memory_write (project_id, user_id, idem_key, rpc, response, created_at)
             SELECT 'p', 'u', 'r' || $1::text || '-' || g, 'AdjustHeat', ''::bytea,
                    now() - interval '45 days'
             FROM generate_series(1, 2500) g",
        )
        .bind(round)
        .execute(&world.pool)
        .await
        .expect("claims");
        sqlx::query(
            "INSERT INTO memory (id, version, project_id, owner_user_id, visibility,
                                 created_by, updated_by, created_at, updated_at, deleted_at,
                                 content)
             SELECT 'yadgar:memory:r' || $1::text || '-' || g, 1, 'p', 'u', 1, 'u', 'u',
                    now(), now(), now() - interval '45 days', 'x'
             FROM generate_series(1, 2500) g",
        )
        .bind(round)
        .execute(&world.pool)
        .await
        .expect("tombstones");

        let barrier = Arc::new(Barrier::new(2));
        let mut tasks = Vec::new();
        for pool in [a.clone(), b.clone()] {
            let (claims, tombs, barrier) = (claims.clone(), tombs.clone(), barrier.clone());
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                // BOTH sweeps, as one replica's two loops run them.
                let c = run_pass(&pool, &claims, &ClaimBatch);
                let t = run_pass(&pool, &tombs, &TombstoneBatch);
                tokio::join!(c, t)
            }));
        }
        let (mut claimed, mut erased) = (0, 0);
        for task in tasks {
            let (c, t) = task.await.expect("pass task");
            assert_eq!(c.outcome, Outcome::Ok, "round {round}: {c:?}");
            assert_eq!(t.outcome, Outcome::Ok, "round {round}: {t:?}");
            claimed += c.deleted;
            erased += t.deleted;
        }
        assert_eq!(claimed, 2500, "round {round}: each claim deleted once");
        assert_eq!(erased, 2500, "round {round}: each row deleted once");
        assert_eq!(world.rows().await, 0, "round {round}");
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM memory_write")
            .fetch_one(&world.pool)
            .await
            .expect("count");
        assert_eq!(left, 0, "round {round}");
    }

    let text = String::from_utf8(log.0.lock().expect("log").clone()).expect("utf8");
    for line in text.lines() {
        assert!(
            !line.contains(" WARN ") && !line.contains(" ERROR "),
            "a replica logged: {line}"
        );
    }
}

/// A peer that holds old rows does not stall or fail a pass: `SKIP LOCKED`
/// passes the held rows by, deletes the rest, and the next pass finishes once
/// the peer lets go. Without it the batch would wait on the peer's lock and the
/// pass would end `Deadlock` (55P03) at the pool's `lock_timeout`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_holding_old_rows_is_passed_by_not_waited_on() {
    let db = "memory_db_sweep_held";
    let world = World::fresh(db).await;
    let options: PgConnectOptions = format!("{}/{db}", support::base_dsn())
        .parse::<PgConnectOptions>()
        .expect("dsn")
        .disable_statement_logging();
    let sweeper = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET lock_timeout = '2s'")
                    .execute(conn)
                    .await
                    .map(|_| ())
            })
        })
        .connect_with(options)
        .await
        .expect("pool");
    sqlx::query(
        "INSERT INTO memory_write (project_id, user_id, idem_key, rpc, response, created_at)
         SELECT 'p', 'u', 'k' || g, 'AdjustHeat', ''::bytea, now() - interval '45 days'
         FROM generate_series(1, 20) g",
    )
    .execute(&world.pool)
    .await
    .expect("claims");

    // The peer: a batch in flight, holding five old rows.
    let mut peer = world.pool.begin().await.expect("peer");
    sqlx::query(
        "SELECT 1 FROM memory_write WHERE idem_key IN ('k1','k2','k3','k4','k5') FOR UPDATE",
    )
    .fetch_all(&mut *peer)
    .await
    .expect("peer holds");

    let spec = sweep::claim_spec(30).expect("spec");
    let report = run_pass(&sweeper, &spec, &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");
    assert_eq!(report.deleted, 15, "the unheld rows go: {report:?}");

    peer.commit().await.expect("peer commits");
    let report = run_pass(&sweeper, &spec, &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");
    assert_eq!(report.deleted, 5, "the next pass finishes: {report:?}");
}
