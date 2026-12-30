//! The `AdjustHeat` claim sweep (plan M21, ADR-1720, ADR-1841, ADR-1722):
//! `memory_write` rows whose `rpc` is `AdjustHeat` and whose `created_at` is
//! older than `retention.claimDays` are deleted. Claims of every other RPC stay.

mod support;

use std::time::Duration;

use support::memory::*;
use support::World;
use tonic::{Request, Status};
use yadgar_memory_db::pb::yadgar::common::v1::{Idempotency, Scope};
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::AdjustHeatRequest;
use yadgar_memory_db::sweep::{self, ClaimBatch};
use yadgar_sweep::pg::run_pass;
use yadgar_sweep::{Outcome, SweepSpec};

const DAYS: u32 = 30;

async fn adjust(world: &World, scope: &Scope, id: &str, key: &str) -> Result<f64, Status> {
    world
        .db
        .adjust_heat(Request::new(AdjustHeatRequest {
            idempotency: Some(Idempotency { key: key.into() }),
            scope: Some(scope.clone()),
            id: id.into(),
            decay: 1.0,
            delta: 1.0,
        }))
        .await
        .map(|r| r.into_inner().heat)
}

async fn pass(world: &World) -> yadgar_sweep::PassReport {
    let spec = sweep::claim_spec(DAYS).expect("spec");
    run_pass(&world.pool, &spec, &ClaimBatch).await
}

async fn age(world: &World, key: &str, interval: &'static str) {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE memory_write SET created_at = now() - interval '{interval}' WHERE idem_key = $1"
    )))
    .bind(key)
    .execute(&world.pool)
    .await
    .expect("age");
}

async fn claim_exists(world: &World, key: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM memory_write WHERE idem_key = $1)")
        .bind(key)
        .fetch_one(&world.pool)
        .await
        .expect("exists")
}

/// § M21: "Given `AdjustHeat` claims older and newer than the replay window,
/// and a `CreateMemory` claim older than the window, when the claim sweep runs,
/// then only the older `AdjustHeat` claims are deleted."
#[tokio::test]
async fn only_the_older_adjust_heat_claims_are_deleted() {
    let world = World::fresh("memory_db_sweep_claim_only").await;
    let id = world.created_keyed_id("create-old").await;
    adjust(&world, &s1(), &id, "heat-old")
        .await
        .expect("adjust");
    adjust(&world, &s1(), &id, "heat-old-2")
        .await
        .expect("adjust");
    adjust(&world, &s1(), &id, "heat-new")
        .await
        .expect("adjust");
    age(&world, "create-old", "400 days").await;
    age(&world, "heat-old", "31 days").await;
    age(&world, "heat-old-2", "400 days").await;
    age(&world, "heat-new", "29 days").await;

    let report = pass(&world).await;

    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");
    assert_eq!(report.deleted, 2, "{report:?}");
    assert!(!claim_exists(&world, "heat-old").await);
    assert!(!claim_exists(&world, "heat-old-2").await);
    assert!(claim_exists(&world, "heat-new").await, "inside the window");
    assert!(
        claim_exists(&world, "create-old").await,
        "a CreateMemory claim is never pruned"
    );
}

/// One second either side of the window.
#[tokio::test]
async fn one_second_either_side_of_the_window() {
    let world = World::fresh("memory_db_sweep_claim_edge").await;
    let id = world.created_keyed_id("c").await;
    adjust(&world, &s1(), &id, "past").await.expect("adjust");
    adjust(&world, &s1(), &id, "inside").await.expect("adjust");
    age(&world, "past", "30 days 1 second").await;
    age(&world, "inside", "29 days 23 hours 59 minutes 59 seconds").await;

    pass(&world).await;

    assert!(!claim_exists(&world, "past").await);
    assert!(claim_exists(&world, "inside").await);
}

/// § M21 (the narrowed promise M13 documents): "Given an `AdjustHeat` whose
/// claim was pruned, when it is sent again with the same key, then heat moves
/// again."
#[tokio::test]
async fn a_pruned_claim_lets_the_same_key_move_heat_again() {
    let world = World::fresh("memory_db_sweep_claim_replay").await;
    let id = world.created_keyed_id("c").await;
    let first = adjust(&world, &s1(), &id, "k").await.expect("adjust");
    // CONTROL: inside the window the same key replays and heat does not move.
    let replay = adjust(&world, &s1(), &id, "k").await.expect("replay");
    assert_eq!(replay, first, "a claim inside the window replays");

    age(&world, "k", "40 days").await;
    pass(&world).await;
    let again = adjust(&world, &s1(), &id, "k").await.expect("after prune");

    assert_eq!(again, first + 1.0, "the pruned key is a new write");
}

/// A batch fills itself: 12 old claims in batches of 5 are 5, 5 and a short 2.
#[tokio::test]
async fn a_batch_fills_itself_and_a_short_batch_means_nothing_is_left() {
    let world = World::fresh("memory_db_sweep_claim_fill").await;
    sqlx::query(
        "INSERT INTO memory_write (project_id, user_id, idem_key, rpc, response, created_at)
         SELECT 'p', 'u', 'k' || g, 'AdjustHeat', ''::bytea, now() - interval '45 days'
         FROM generate_series(1, 12) g",
    )
    .execute(&world.pool)
    .await
    .expect("seed");
    let spec = SweepSpec::new(
        sweep::MODULE,
        sweep::CLAIM,
        DAYS,
        5,
        100,
        Duration::from_secs(3600),
    )
    .expect("spec");

    let report = run_pass(&world.pool, &spec, &ClaimBatch).await;

    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");
    assert_eq!(report.deleted, 12, "{report:?}");
    assert_eq!(report.batches, 3, "{report:?}");
}

#[test]
fn the_spec_is_the_contract_constants_and_the_given_window() {
    let spec = sweep::claim_spec(30).expect("spec");
    assert_eq!(spec.module(), "memorydb");
    assert_eq!(spec.kind(), "claim");
    assert_eq!(spec.retention_days(), 30);
    assert_eq!(spec.batch_size(), 1000);
    assert_eq!(spec.batch_cap(), 100);
    assert_eq!(spec.interval(), Duration::from_secs(3600));
    assert!(sweep::claim_spec(0).is_err());
}

/// The `rpc` the sweep selects is the one `AdjustHeat` records, read from the
/// table and not restated: a rename of either side reds this.
#[tokio::test]
async fn the_swept_rpc_is_the_one_adjust_heat_records() {
    let world = World::fresh("memory_db_sweep_claim_rpc").await;
    let id = world.created_keyed_id("c").await;
    adjust(&world, &s1(), &id, "k").await.expect("adjust");
    let rpc: String = sqlx::query_scalar("SELECT rpc FROM memory_write WHERE idem_key = 'k'")
        .fetch_one(&world.pool)
        .await
        .expect("rpc");
    assert_eq!(rpc, "AdjustHeat");
    assert_eq!(sweep::CLAIM_RPC, rpc);
}

trait Created {
    async fn created_keyed_id(&self, key: &str) -> String;
}

impl Created for World {
    /// A memory created under `key`, whose own claim is a `CreateMemory` one.
    async fn created_keyed_id(&self, key: &str) -> String {
        self.create_keyed(&s1(), c1(), key)
            .await
            .expect("create")
            .meta
            .expect("meta")
            .id
    }
}
