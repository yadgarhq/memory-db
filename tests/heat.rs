//! `AdjustHeat` (plan M14, ADR-1637 MQ3 (b), ADR-1834): `heat = heat * decay
//! + delta` in one atomic statement, owner reach, version-neutral, every
//! refusal `AdjustHeatRequest`'s comment documents.

mod support;

use std::sync::Arc;

use support::memory::*;
use support::World;
use tonic::{Code, Request, Status};
use yadgar_memory_db::pb::yadgar::common::v1::{Idempotency, Scope, ScopeProjectClass, Visibility};
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;
use yadgar_store::idem;
use yadgar_store::sqlstate::DEADLOCK_RETRIES;

const MISSING: &str = "yadgar:memory:00000000-0000-7000-8000-000000000000";

/// `AdjustHeat` helpers on `World`, kept in this file so the shared support
/// module stays the M3/M4 fixture.
trait Adjust {
    async fn adjust_keyed(
        &self,
        scope: &Scope,
        id: &str,
        decay: f64,
        delta: f64,
        key: &str,
    ) -> Result<f64, Status>;
    async fn adjust(&self, scope: &Scope, id: &str, decay: f64, delta: f64) -> Result<f64, Status>;
}

impl Adjust for World {
    async fn adjust_keyed(
        &self,
        scope: &Scope,
        id: &str,
        decay: f64,
        delta: f64,
        key: &str,
    ) -> Result<f64, Status> {
        self.db
            .adjust_heat(Request::new(AdjustHeatRequest {
                idempotency: Some(Idempotency { key: key.into() }),
                scope: Some(scope.clone()),
                id: id.into(),
                decay,
                delta,
            }))
            .await
            .map(|r| r.into_inner().heat)
    }

    async fn adjust(&self, scope: &Scope, id: &str, decay: f64, delta: f64) -> Result<f64, Status> {
        self.adjust_keyed(scope, id, decay, delta, &fresh_key())
            .await
    }
}

/// The stored heat, version, `updated_at` (µs) and `updated_by`, read past
/// every predicate.
async fn stored(world: &World, id: &str) -> (f64, i64, i64, String) {
    sqlx::query_as(
        "SELECT heat, version, (EXTRACT(EPOCH FROM updated_at) * 1000000)::BIGINT, updated_by
         FROM memory WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&world.pool)
    .await
    .expect("row")
}

async fn claims(world: &World) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM memory_write")
        .fetch_one(&world.pool)
        .await
        .expect("claims")
}

/// Set heat through the shipped `UpdateMemory(mask heat)` path.
async fn set_heat(world: &World, id: &str, version: u64, heat: f64) {
    world
        .update(
            &s1(),
            id,
            version,
            Memory {
                heat,
                ..Default::default()
            },
            &["heat"],
        )
        .await
        .expect("update heat");
}

/// A record at version 3 with heat 1.0: two content updates after the create.
async fn at_version_3(world: &World) -> String {
    let id = world.created(&s1(), c1()).await;
    for (v, text) in [(1, "c2"), (2, "c3")] {
        world
            .update(
                &s1(),
                &id,
                v,
                Memory {
                    content: text.into(),
                    ..Default::default()
                },
                &["content"],
            )
            .await
            .expect("content update");
    }
    id
}

#[tokio::test]
async fn adjust_heat_applies_decay_then_delta_and_keeps_the_version() {
    let world = World::fresh("memory_db_heat_formula").await;
    let id = at_version_3(&world).await;
    let (heat, version, updated_at, updated_by) = stored(&world, &id).await;
    assert_eq!((heat, version), (1.0, 3));
    let answer = world.adjust(&s1(), &id, 0.5, 2.0).await.expect("adjust");
    assert_eq!(answer, 2.5);
    let after = stored(&world, &id).await;
    assert_eq!(after, (2.5, 3, updated_at, updated_by), "only heat moves");
    let read = world.get(&s1(), &id).await.expect("get");
    assert_eq!(read.heat, 2.5);
    assert_eq!(read.meta.expect("meta").version, 3);
}

#[tokio::test]
async fn updated_at_and_updated_by_do_not_move() {
    let world = World::fresh("memory_db_heat_neutral").await;
    let id = world.created(&s1(), c1()).await;
    // Push updated_at and updated_by to values AdjustHeat's now() and its
    // caller could not produce, so a write of either would show.
    world
        .set(
            &id,
            "updated_at = TIMESTAMPTZ '2001-02-03 04:05:06+00', updated_by = 'someone'",
        )
        .await;
    let before = stored(&world, &id).await;
    world.adjust(&s1(), &id, 1.0, 1.0).await.expect("adjust");
    let after = stored(&world, &id).await;
    assert_eq!(after.0, 2.0);
    assert_eq!(
        (after.1, after.2, &after.3),
        (before.1, before.2, &before.3)
    );
    assert_eq!(after.3, "someone");
}

#[tokio::test]
async fn decay_zero_discards_heat_and_decay_one_keeps_it() {
    let world = World::fresh("memory_db_heat_decay_bounds").await;
    let id = world.created(&s1(), c1()).await;
    assert_eq!(world.adjust(&s1(), &id, 1.0, 0.0).await.expect("1"), 1.0);
    assert_eq!(world.adjust(&s1(), &id, 0.0, 0.25).await.expect("0"), 0.25);
}

#[tokio::test]
async fn a_negative_result_is_stored_without_a_clamp() {
    let world = World::fresh("memory_db_heat_negative").await;
    let id = world.created(&s1(), c1()).await;
    assert_eq!(
        world.adjust(&s1(), &id, 0.0, -2.0).await.expect("neg"),
        -2.0
    );
    assert_eq!(stored(&world, &id).await.0, -2.0);
}

#[tokio::test]
async fn a_hundred_concurrent_adjustments_all_apply() {
    let world = Arc::new(World::with_pool_size("memory_db_heat_concurrent", 8).await);
    let id = world.created(&s1(), c1()).await;
    let mut handles = Vec::new();
    for _ in 0..100 {
        let (world, id) = (world.clone(), id.clone());
        handles.push(tokio::spawn(async move {
            world.adjust(&s1(), &id, 1.0, 1.0).await
        }));
    }
    for h in handles {
        h.await.expect("join").expect("every adjustment applies");
    }
    let (heat, version, _, _) = stored(&world, &id).await;
    assert_eq!(heat, 101.0, "no adjustment is lost");
    assert_eq!(version, 1);
    assert_eq!(
        claims(&world).await,
        1 + 100,
        "the create's claim and one per key"
    );
}

#[tokio::test]
async fn two_parallel_adjustments_on_one_row_both_apply() {
    let world = Arc::new(World::with_pool_size("memory_db_heat_two", 4).await);
    let id = world.created(&s1(), c1()).await;
    let s = s1();
    let (a, b) = tokio::join!(
        world.adjust(&s, &id, 1.0, 1.0),
        world.adjust(&s, &id, 1.0, 1.0)
    );
    let mut answers = [a.expect("a"), b.expect("b")];
    answers.sort_by(f64::total_cmp);
    assert_eq!(answers, [2.0, 3.0], "each sees the other's committed heat");
    assert_eq!(stored(&world, &id).await.0, 3.0);
}

#[tokio::test]
async fn an_update_at_the_same_version_succeeds_alongside_adjust_heat() {
    let world = Arc::new(World::with_pool_size("memory_db_heat_with_update", 4).await);
    let id = at_version_3(&world).await;
    let s = s1();
    let (heat, update) = tokio::join!(
        world.adjust(&s, &id, 1.0, 1.0),
        world.update(
            &s,
            &id,
            3,
            Memory {
                content: "c4".into(),
                ..Default::default()
            },
            &["content"],
        )
    );
    assert_eq!(heat.expect("adjust"), 2.0);
    assert_eq!(update.expect("update").meta.expect("meta").version, 4);
    let read = world.get(&s1(), &id).await.expect("get");
    assert_eq!((read.content.as_str(), read.heat), ("c4", 2.0));
}

#[tokio::test]
async fn a_replay_returns_the_stored_heat_and_moves_nothing() {
    let world = World::fresh("memory_db_heat_replay").await;
    let id = world.created(&s1(), c1()).await;
    let first = world
        .adjust_keyed(&s1(), &id, 1.0, 1.0, "k5")
        .await
        .expect("first");
    assert_eq!(first, 2.0);
    // Another key moves heat in between, so a replay that recomputed would
    // answer 4.0 and store 4.0.
    world.adjust(&s1(), &id, 1.0, 1.0).await.expect("other key");
    let again = world
        .adjust_keyed(&s1(), &id, 1.0, 1.0, "k5")
        .await
        .expect("replay");
    assert_eq!(again, first, "the replay is the first answer");
    assert_eq!(stored(&world, &id).await.0, 3.0, "k5 moved heat once");
    let (count, rpc, created): (i64, String, bool) = sqlx::query_as(
        "SELECT count(*) OVER (), rpc, created_at IS NOT NULL
         FROM memory_write WHERE idem_key = 'k5'",
    )
    .fetch_one(&world.pool)
    .await
    .expect("claim");
    assert_eq!((count, rpc.as_str(), created), (1, "AdjustHeat", true));
}

#[tokio::test]
async fn a_reused_key_with_a_different_request_is_refused() {
    let world = World::fresh("memory_db_heat_differs").await;
    let id = world.created(&s1(), c1()).await;
    world
        .adjust_keyed(&s1(), &id, 1.0, 1.0, "k6")
        .await
        .expect("first");
    for (decay, delta) in [(0.5, 1.0), (1.0, 2.0)] {
        let status = world
            .adjust_keyed(&s1(), &id, decay, delta, "k6")
            .await
            .expect_err("different payload");
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(status.message(), idem::DIFFERENT_REQUEST);
    }
    let other = world.created(&s1(), c1()).await;
    let status = world
        .adjust_keyed(&s1(), &other, 1.0, 1.0, "k6")
        .await
        .expect_err("different id");
    assert_eq!(status.message(), idem::DIFFERENT_REQUEST);
    assert_eq!(stored(&world, &id).await.0, 2.0);
    assert_eq!(stored(&world, &other).await.0, 1.0);
}

#[tokio::test]
async fn a_key_used_by_another_rpc_is_refused() {
    let world = World::fresh("memory_db_heat_other_rpc").await;
    world.create_keyed(&s1(), c1(), "k7").await.expect("create");
    let id = world.created(&s1(), c1()).await;
    let status = world
        .adjust_keyed(&s1(), &id, 1.0, 1.0, "k7")
        .await
        .expect_err("key belongs to CreateMemory");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(status.message(), idem::DIFFERENT_OPERATION);
    assert_eq!(stored(&world, &id).await.0, 1.0);
}

#[tokio::test]
async fn an_empty_key_adjusts_and_records_no_claim() {
    let world = World::fresh("memory_db_heat_empty_key").await;
    let id = world.created(&s1(), c1()).await;
    let before = claims(&world).await;
    assert_eq!(
        world
            .adjust_keyed(&s1(), &id, 1.0, 1.0, "")
            .await
            .expect("a"),
        2.0
    );
    assert_eq!(
        world
            .adjust_keyed(&s1(), &id, 1.0, 1.0, "")
            .await
            .expect("b"),
        3.0,
        "no claim, so no replay"
    );
    assert_eq!(claims(&world).await, before);
}

#[tokio::test]
async fn bad_decay_or_delta_is_invalid_argument_before_any_write() {
    let world = World::fresh("memory_db_heat_inputs").await;
    let id = world.created(&s1(), c1()).await;
    let row = world.row_text(&id).await;
    let before = claims(&world).await;
    let cases = [
        (-0.1, 1.0, "decay"),
        (1.000_000_1, 1.0, "decay"),
        (f64::NAN, 1.0, "decay"),
        (f64::INFINITY, 1.0, "decay"),
        (f64::NEG_INFINITY, 1.0, "decay"),
        (0.5, f64::NAN, "delta"),
        (0.5, f64::INFINITY, "delta"),
        (0.5, f64::NEG_INFINITY, "delta"),
    ];
    for (decay, delta, field) in cases {
        let status = world
            .adjust(&s1(), &id, decay, delta)
            .await
            .expect_err("refused");
        assert_eq!(status.code(), Code::InvalidArgument, "{decay} {delta}");
        assert!(status.message().contains(field), "{status:?}");
    }
    // Input refusals come before reach: a missing id is refused the same way.
    let status = world
        .adjust(&s1(), MISSING, 2.0, 1.0)
        .await
        .expect_err("refused");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(world.row_text(&id).await, row);
    assert_eq!(claims(&world).await, before, "no claim taken");
}

#[tokio::test]
async fn a_non_finite_result_is_invalid_argument_and_nothing_is_stored() {
    let world = World::fresh("memory_db_heat_overflow").await;
    let id = world.created(&s1(), c1()).await;
    set_heat(&world, &id, 1, 1e308).await;
    let row = world.row_text(&id).await;
    let before = claims(&world).await;
    for delta in [1e308, f64::MAX] {
        let status = world
            .adjust(&s1(), &id, 1.0, delta)
            .await
            .expect_err("overflows");
        assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
        assert!(status.message().contains("finite"), "{status:?}");
    }
    set_heat(&world, &id, 2, -1e308).await;
    let status = world
        .adjust(&s1(), &id, 1.0, -1e308)
        .await
        .expect_err("overflows negative");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_ne!(world.row_text(&id).await, row, "the heat update moved it");
    assert_eq!(stored(&world, &id).await.0, -1e308, "nothing stored");
    assert_eq!(claims(&world).await, before + 1, "only the update's claim");
}

#[tokio::test]
async fn reach_is_checked_before_the_result() {
    let world = World::fresh("memory_db_heat_reach_first").await;
    let id = world.created(&s1(), c1()).await;
    set_heat(&world, &id, 1, 1e308).await;
    let other = scope(U2, P_A, ScopeProjectClass::Org);
    let status = world
        .adjust(&other, &id, 1.0, 1e308)
        .await
        .expect_err("out of reach");
    assert_eq!(status.code(), Code::NotFound);
}

#[tokio::test]
async fn a_product_that_underflows_stores_the_ieee_result() {
    let world = World::fresh("memory_db_heat_underflow").await;
    let id = world.created(&s1(), c1()).await;
    // The smallest subnormal times 0.5 rounds to 0 (ties to even). PostgreSQL's
    // float8 multiply raises 22003 there; the stored result is IEEE's.
    set_heat(&world, &id, 1, f64::from_bits(1)).await;
    assert_eq!(world.adjust(&s1(), &id, 0.5, 0.0).await.expect("u"), 0.0);
    set_heat(&world, &id, 2, 1e-200).await;
    assert_eq!(world.adjust(&s1(), &id, 1e-200, 3.0).await.expect("u"), 3.0);
    // A subnormal product is no underflow and is kept exactly.
    set_heat(&world, &id, 3, 1e-310).await;
    assert_eq!(
        world.adjust(&s1(), &id, 0.5, 0.0).await.expect("s"),
        1e-310 * 0.5
    );
    // Just above the rounding boundary the product is the smallest subnormal,
    // not 0.
    set_heat(&world, &id, 4, f64::from_bits(1)).await;
    let decay = 0.500_000_000_000_1;
    assert_eq!(f64::from_bits(1) * decay, f64::from_bits(1));
    assert_eq!(
        world.adjust(&s1(), &id, decay, 0.0).await.expect("b"),
        f64::from_bits(1)
    );
    // An odd multiple of half an ulp rounds to even, away from 0.
    set_heat(&world, &id, 5, f64::from_bits(3)).await;
    assert_eq!(
        world.adjust(&s1(), &id, 0.5, 0.0).await.expect("e"),
        f64::from_bits(3) * 0.5
    );
    assert_eq!(
        stored(&world, &id).await.1,
        6,
        "AdjustHeat kept the version"
    );
}

#[tokio::test]
async fn missing_deleted_expired_and_out_of_reach_answer_one_not_found() {
    let world = World::fresh("memory_db_heat_not_found").await;
    let missing = world
        .adjust(&s1(), MISSING, 1.0, 1.0)
        .await
        .expect_err("missing");
    assert_eq!(missing.code(), Code::NotFound);
    let text = missing.message().to_string();

    let deleted = world.created(&s1(), c1()).await;
    world.delete(&s1(), &deleted, 1).await.expect("delete");
    let expired = world.created(&s1(), c1()).await;
    world
        .set(&expired, "valid_until = now() - INTERVAL '1 second'")
        .await;
    // PROJECT-visible: readable by U2 in P_A, still not U2's to adjust.
    let shared = world
        .created(&s1(), with_visibility(c1(), Visibility::Project, ""))
        .await;
    assert!(world
        .get(&scope(U2, P_A, ScopeProjectClass::Org), &shared)
        .await
        .is_ok());

    let cases = [
        (s1(), deleted.clone(), "deleted"),
        (s1(), expired.clone(), "expired"),
        (
            scope(U2, P_A, ScopeProjectClass::Org),
            shared.clone(),
            "another owner",
        ),
        (
            scope(U1, P_B, ScopeProjectClass::Org),
            shared.clone(),
            "another project",
        ),
    ];
    let before = claims(&world).await;
    for (scope, id, why) in cases {
        let row = world.row_text(&id).await;
        let status = world.adjust(&scope, &id, 1.0, 1.0).await.expect_err(why);
        assert_eq!(status.code(), Code::NotFound, "{why}");
        assert_eq!(status.message(), text, "{why}: one text for every miss");
        assert_eq!(world.row_text(&id).await, row, "{why}: nothing written");
    }
    assert_eq!(claims(&world).await, before, "a miss keeps no claim");
}

#[tokio::test]
async fn a_missing_scope_is_refused() {
    let world = World::fresh("memory_db_heat_no_scope").await;
    let status = world
        .db
        .adjust_heat(Request::new(AdjustHeatRequest {
            id: MISSING.into(),
            decay: 1.0,
            ..Default::default()
        }))
        .await
        .expect_err("no scope");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("scope"));
}

#[tokio::test]
async fn update_memory_with_mask_heat_still_bumps_the_version() {
    let world = World::fresh("memory_db_heat_update_path").await;
    let id = world.created(&s1(), c1()).await;
    set_heat(&world, &id, 1, 7.0).await;
    let (heat, version, _, _) = stored(&world, &id).await;
    assert_eq!((heat, version), (7.0, 2));
}

/// Make every UPDATE of `memory` raise `sqlstate` for its first `times`
/// attempts (the technique of `tests/create_contention.rs`).
async fn raise_on_update(world: &World, sqlstate: &str, times: i64) {
    let sql = format!(
        "CREATE SEQUENCE attempts;
         CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF nextval('attempts') <= {times} THEN
             RAISE EXCEPTION 'injected' USING ERRCODE = '{sqlstate}';
           END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER boom BEFORE UPDATE ON memory
           FOR EACH ROW EXECUTE FUNCTION boom();"
    );
    // AUDIT: both arguments are literals in this file.
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&world.pool)
        .await
        .expect("trigger");
}

#[tokio::test]
async fn adjust_heat_retries_a_deadlock_with_one_claim() {
    let world = World::fresh("memory_db_heat_deadlock").await;
    let id = world.created(&s1(), c1()).await;
    let before = claims(&world).await;
    raise_on_update(&world, "40P01", i64::from(DEADLOCK_RETRIES)).await;
    let heat = world
        .adjust_keyed(&s1(), &id, 1.0, 1.0, "k8")
        .await
        .expect("the last retry succeeds");
    assert_eq!(heat, 2.0);
    assert_eq!(stored(&world, &id).await.0, 2.0, "applied once");
    assert_eq!(claims(&world).await, before + 1);
}

#[tokio::test]
async fn adjust_heat_meets_a_lock_timeout_as_unavailable() {
    let world = World::fresh("memory_db_heat_lock_timeout").await;
    let id = world.created(&s1(), c1()).await;
    raise_on_update(&world, "55P03", i64::MAX).await;
    let status = world
        .adjust(&s1(), &id, 1.0, 1.0)
        .await
        .expect_err("lock timeout");
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(stored(&world, &id).await.0, 1.0);
}

#[tokio::test]
async fn a_non_finite_stored_heat_is_refused_and_nothing_is_stored() {
    let world = World::fresh("memory_db_heat_stored_non_finite").await;
    for (bad, decay) in [
        ("'NaN'", 0.5),
        ("'Infinity'", 0.5),
        ("'-Infinity'", 1.0),
        ("'Infinity'", 0.0),
    ] {
        let id = world.created(&s1(), c1()).await;
        // No RPC stores a non-finite heat; this row is written past the service.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE memory SET heat = {bad} WHERE id = $1"
        )))
        .bind(&id)
        .execute(&world.pool)
        .await
        .expect("set");
        let row = world.row_text(&id).await;
        let before = claims(&world).await;
        let status = world
            .adjust(&s1(), &id, decay, 1.0)
            .await
            .expect_err("non-finite result");
        assert_eq!(status.code(), Code::InvalidArgument, "{bad}: {status:?}");
        assert!(status.message().contains("finite"), "{status:?}");
        assert_eq!(world.row_text(&id).await, row, "{bad}: nothing stored");
        assert_eq!(claims(&world).await, before, "{bad}: no claim recorded");
    }
}

#[tokio::test]
async fn two_concurrent_calls_with_one_key_apply_once() {
    let world = Arc::new(World::with_pool_size("memory_db_heat_same_key", 4).await);
    let id = world.created(&s1(), c1()).await;
    let before = claims(&world).await;
    let s = s1();
    let (a, b) = tokio::join!(
        world.adjust_keyed(&s, &id, 1.0, 1.0, "k9"),
        world.adjust_keyed(&s, &id, 1.0, 1.0, "k9")
    );
    let (a, b) = (a.expect("a"), b.expect("b"));
    assert_eq!((a, b), (2.0, 2.0), "both answers carry the one application");
    assert_eq!(stored(&world, &id).await.0, 2.0, "applied once");
    assert_eq!(claims(&world).await, before + 1, "one claim");
}
