//! ADR-1616 on `CreateMemory`, against REAL engine errors. A BEFORE INSERT
//! trigger on `memory` raises 40P01 or 55P03 on chosen attempts, counted by a
//! sequence (a sequence survives the rollback, so it counts attempts). The
//! error is the engine's own, so `classify` sees a real `PgDatabaseError`.

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_store::sqlstate::DEADLOCK_RETRIES;

/// Make every INSERT into `memory` raise `sqlstate` for its first `times`
/// attempts, then succeed.
async fn raise_on_insert(world: &World, sqlstate: &str, times: i64) {
    let sql = format!(
        "CREATE SEQUENCE attempts;
         CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF nextval('attempts') <= {times} THEN
             RAISE EXCEPTION 'injected' USING ERRCODE = '{sqlstate}';
           END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER boom BEFORE INSERT ON memory
           FOR EACH ROW EXECUTE FUNCTION boom();"
    );
    // AUDIT: both arguments are literals in this file.
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&world.pool)
        .await
        .expect("trigger");
}

async fn attempts(world: &World) -> i64 {
    sqlx::query_scalar("SELECT last_value FROM attempts")
        .fetch_one(&world.pool)
        .await
        .expect("attempts")
}

async fn claims(world: &World) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM memory_write")
        .fetch_one(&world.pool)
        .await
        .expect("claims")
}

#[tokio::test]
async fn a_create_retries_a_deadlock_and_then_succeeds_with_one_claim() {
    let world = World::fresh("memory_db_create_deadlock_retry").await;
    raise_on_insert(&world, "40P01", i64::from(DEADLOCK_RETRIES)).await;
    let key = fresh_key();
    let first = world
        .create_keyed(&s1(), c1(), &key)
        .await
        .expect("the last retry succeeds");
    assert_eq!(attempts(&world).await, i64::from(DEADLOCK_RETRIES) + 1);
    assert_eq!(world.rows().await, 1);
    assert_eq!(claims(&world).await, 1, "a rolled-back claim is not kept");
    // The retried attempt did not mistake its own earlier claim for a replay,
    // and the committed claim replays the answer it recorded.
    let again = world.create_keyed(&s1(), c1(), &key).await.expect("replay");
    assert_eq!(first.meta.expect("meta").id, again.meta.expect("meta").id);
    assert_eq!(world.rows().await, 1);
}

#[tokio::test]
async fn a_create_that_keeps_deadlocking_is_unavailable_after_the_budget() {
    let world = World::fresh("memory_db_create_deadlock_spent").await;
    raise_on_insert(&world, "40P01", i64::MAX).await;
    let status = world
        .create(&s1(), c1())
        .await
        .expect_err("every attempt deadlocks");
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(attempts(&world).await, i64::from(DEADLOCK_RETRIES) + 1);
    assert_eq!(world.rows().await, 0);
    assert_eq!(claims(&world).await, 0);
}

#[tokio::test]
async fn a_create_that_meets_a_lock_timeout_is_unavailable_at_once() {
    let world = World::fresh("memory_db_create_lock_timeout").await;
    raise_on_insert(&world, "55P03", i64::MAX).await;
    let status = world
        .create(&s1(), c1())
        .await
        .expect_err("the lock times out");
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(attempts(&world).await, 1, "no retry");
}
