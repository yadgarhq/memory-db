//! The tombstone sweep (plan M21, ADR-1719 BGQ5, ADR-1721, ADR-1722 BGQ10):
//! a soft-deleted `memory` row is erased once `deleted_at` is older than
//! `retention.tombstoneDays`, and nothing else is.
//!
//! The loop, the isolation, the error policy and the metrics are the shared
//! `yadgar-sweep` crate's. These tests call its PostgreSQL pass directly and
//! age rows with `UPDATE`, so no test waits for a clock.

mod support;

use std::time::Duration;

use support::memory::*;
use support::World;
use yadgar_memory_db::sweep::{self, TombstoneBatch};
use yadgar_sweep::pg::run_pass;
use yadgar_sweep::{Outcome, SweepSpec};

const DAYS: u32 = 30;

async fn pass(world: &World) -> yadgar_sweep::PassReport {
    let spec = sweep::tombstone_spec(DAYS).expect("spec");
    run_pass(&world.pool, &spec, &TombstoneBatch).await
}

async fn present(world: &World, id: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM memory WHERE id = $1)")
        .bind(id)
        .fetch_one(&world.pool)
        .await
        .expect("exists")
}

/// § M21: "Given `retention.tombstoneDays` 30, a row deleted 31 days ago and a
/// row deleted 29 days ago, when the tombstone sweep runs, then the first row
/// is gone from `memory` and the second remains."
#[tokio::test]
async fn a_row_deleted_31_days_ago_is_erased_and_one_deleted_29_days_ago_stays() {
    let world = World::fresh("memory_db_sweep_tomb_days").await;
    let old = world.created(&s1(), c1()).await;
    let recent = world.created(&s1(), c1()).await;
    world
        .set(&old, "deleted_at = now() - interval '31 days'")
        .await;
    world
        .set(&recent, "deleted_at = now() - interval '29 days'")
        .await;

    let report = pass(&world).await;

    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");
    assert_eq!(report.deleted, 1, "{report:?}");
    assert!(
        !present(&world, &old).await,
        "the 31-day tombstone is erased"
    );
    assert!(present(&world, &recent).await, "the 29-day tombstone stays");
}

/// The cutoff is `now() - 30 days`, read once per pass: one second either side.
#[tokio::test]
async fn one_second_either_side_of_the_window() {
    let world = World::fresh("memory_db_sweep_tomb_edge").await;
    let past = world.created(&s1(), c1()).await;
    let inside = world.created(&s1(), c1()).await;
    world
        .set(&past, "deleted_at = now() - interval '30 days 1 second'")
        .await;
    world
        .set(
            &inside,
            "deleted_at = now() - interval '29 days 23 hours 59 minutes 59 seconds'",
        )
        .await;

    pass(&world).await;

    assert!(!present(&world, &past).await);
    assert!(present(&world, &inside).await);
}

/// § M21 (MO14): "Given a live row and a row whose `valid_until` passed 400
/// days ago but that is not deleted, when the tombstone sweep runs, then both
/// remain." An expired memory is hidden from reads, never erased.
#[tokio::test]
async fn a_live_row_and_a_long_expired_row_both_remain() {
    let world = World::fresh("memory_db_sweep_tomb_expired").await;
    let live = world.created(&s1(), c1()).await;
    let expired = world.created(&s1(), c1()).await;
    world
        .set(&live, "updated_at = now() - interval '400 days'")
        .await;
    world
        .set(&expired, "valid_until = now() - interval '400 days'")
        .await;

    let report = pass(&world).await;

    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");
    assert_eq!(report.deleted, 0, "{report:?}");
    assert!(present(&world, &live).await);
    assert!(present(&world, &expired).await);
    assert_eq!(world.rows().await, 2);
}

/// A row that is both expired and long deleted is erased: the delete is what
/// the window counts.
#[tokio::test]
async fn an_expired_row_that_is_also_long_deleted_is_erased() {
    let world = World::fresh("memory_db_sweep_tomb_both").await;
    let id = world.created(&s1(), c1()).await;
    world
        .set(
            &id,
            "valid_until = now() - interval '400 days', deleted_at = now() - interval '40 days'",
        )
        .await;

    pass(&world).await;

    assert!(!present(&world, &id).await);
}

/// § M21: "Each batch function fills its batch": it deletes up to the limit and
/// returns fewer only when no row older than the cutoff is left, because the
/// crate ends a pass on a short batch.
#[tokio::test]
async fn a_batch_fills_itself_and_a_short_batch_means_nothing_is_left() {
    let world = World::fresh("memory_db_sweep_tomb_fill").await;
    let mut old = Vec::new();
    for _ in 0..12 {
        old.push(world.created(&s1(), c1()).await);
    }
    for id in &old {
        world
            .set(id, "deleted_at = now() - interval '45 days'")
            .await;
    }
    let kept = world.created(&s1(), c1()).await;
    // Batches of 5, so 12 rows are 5, 5, and a short 2.
    let spec = SweepSpec::new(
        sweep::MODULE,
        sweep::TOMBSTONE,
        DAYS,
        5,
        100,
        Duration::from_secs(3600),
    )
    .expect("spec");

    let report = run_pass(&world.pool, &spec, &TombstoneBatch).await;

    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");
    assert_eq!(report.deleted, 12, "{report:?}");
    assert_eq!(report.batches, 3, "{report:?}");
    assert_eq!(world.rows().await, 1);
    assert!(present(&world, &kept).await);
}

/// A pass stopped by its batch cap leaves the rest for the next pass.
#[tokio::test]
async fn a_capped_pass_is_finished_by_the_next() {
    let world = World::fresh("memory_db_sweep_tomb_cap").await;
    for _ in 0..7 {
        let id = world.created(&s1(), c1()).await;
        world
            .set(&id, "deleted_at = now() - interval '45 days'")
            .await;
    }
    let spec = SweepSpec::new(
        sweep::MODULE,
        sweep::TOMBSTONE,
        DAYS,
        3,
        2,
        Duration::from_secs(3600),
    )
    .expect("spec");

    let first = run_pass(&world.pool, &spec, &TombstoneBatch).await;
    assert_eq!(first.outcome, Outcome::Capped, "{first:?}");
    assert_eq!(first.deleted, 6, "{first:?}");
    let second = run_pass(&world.pool, &spec, &TombstoneBatch).await;
    assert_eq!(second.outcome, Outcome::Ok, "{second:?}");
    assert_eq!(world.rows().await, 0);
}

/// The spec names this module's metrics and uses the contract constants.
#[test]
fn the_spec_is_the_contract_constants_and_the_given_window() {
    let spec = sweep::tombstone_spec(30).expect("spec");
    assert_eq!(spec.module(), "memorydb");
    assert_eq!(spec.kind(), "tombstone");
    assert_eq!(spec.retention_days(), 30);
    assert_eq!(spec.batch_size(), 1000);
    assert_eq!(spec.batch_cap(), 100);
    assert_eq!(spec.interval(), Duration::from_secs(3600));
    assert!(
        sweep::tombstone_spec(0).is_err(),
        "a zero window would erase a row at the first pass"
    );
}

/// The loop is the crate's: `start_tombstones` runs a first pass at once and
/// stops when its shutdown future completes.
#[tokio::test]
async fn start_runs_a_first_pass_and_stops_on_shutdown() {
    let world = World::fresh("memory_db_sweep_tomb_start").await;
    let id = world.created(&s1(), c1()).await;
    world
        .set(&id, "deleted_at = now() - interval '45 days'")
        .await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();

    let handle = sweep::start_tombstones(world.pool.clone(), DAYS, async {
        let _ = stopped.await;
    })
    .expect("start");

    for _ in 0..100 {
        if !present(&world, &id).await {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!present(&world, &id).await, "the first pass runs at once");
    stop.send(()).expect("loop is listening");
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("the loop ends on shutdown")
        .expect("no panic");
}

/// ADR-1851 step 3: both windows are stated, so `start` spawns both loops and
/// the tombstone loop erases a row past its window. There is no "no window"
/// arm left to start nothing.
#[tokio::test]
async fn start_spawns_both_loops_and_erases_past_the_stated_window() {
    let world = World::fresh("memory_db_sweep_tomb_spawns2").await;
    let id = world.created(&s1(), c1()).await;
    world
        .set(&id, "deleted_at = now() - interval '4000 days'")
        .await;
    let retention = yadgar_memory_db::boot::Retention::from_env(|key| match key {
        "RETENTION_CLAIM_DAYS" => Some("30".to_owned()),
        "RETENTION_TOMBSTONE_DAYS" => Some("30".to_owned()),
        _ => None,
    })
    .expect("both stated");

    let handles = sweep::start(&world.pool, &retention).expect("start");

    assert_eq!(handles.len(), 2, "one claim loop and one tombstone loop");
    for _ in 0..50 {
        if !present(&world, &id).await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the tombstone loop did not erase the row past its window");
}

/// § M21: "Given the crate, when `cargo tree` runs, then `yadgar-sweep` is a
/// dependency, and `src/` holds no sweep loop of its own." `cargo tree` itself
/// is run in the PR's verification; this reads the same two facts offline.
#[test]
fn the_crate_owns_the_loop() {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let manifest = std::fs::read_to_string(root.join("Cargo.toml")).expect("Cargo.toml");
    let at = manifest
        .find("\nyadgar-sweep = ")
        .expect("yadgar-sweep is a dependency");
    let dependency = &manifest[at..manifest[at..].find("]").map_or(manifest.len(), |e| at + e)];
    assert!(
        dependency.contains("tag = \"v0.1."),
        "pinned by tag: {dependency}"
    );
    assert!(
        dependency.contains("\"postgres\""),
        "the PostgreSQL arm: {dependency}"
    );

    let lock = std::fs::read_to_string(root.join("Cargo.lock")).expect("Cargo.lock");
    assert_eq!(lock.matches("name = \"yadgar-sweep\"").count(), 1);

    // The pass loop, its wait and its retry are the crate's. Only
    // `src/sweep.rs` and `src/boot/retention.rs` are the sweep's own code;
    // `src/sql/retry.rs`'s loop retries a deadlock inside an RPC.
    for file in ["src/sweep.rs", "src/boot/retention.rs"] {
        let text = std::fs::read_to_string(root.join(file)).expect("source");
        let code: String = text
            .lines()
            .filter(|l| !l.trim_start().starts_with("//"))
            .collect::<Vec<_>>()
            .join("\n");
        for forbidden in ["loop {", "sleep(", "interval(", "tokio::time", "retry"] {
            assert!(
                !code.contains(forbidden),
                "{file} holds `{forbidden}`: the sweep loop is the crate's"
            );
        }
        assert!(!code.contains("fn spawn"), "{file} defines a loop starter");
    }
    // The crate's loop is started from `src/sweep.rs` and nowhere else.
    let mut stack = vec![root.join("src")];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("src") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some("rs")
                && !path.ends_with("src/sweep.rs")
            {
                let text = std::fs::read_to_string(&path).expect("source");
                assert!(
                    !text.contains("yadgar_sweep::pg::spawn"),
                    "{} starts the sweep loop; only src/sweep.rs does",
                    path.display()
                );
            }
        }
    }
}
