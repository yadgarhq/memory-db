//! D9 on `CreateMemory`, through `yadgar-store`'s ADR-1620 claim unit on
//! PostgreSQL (`idem::pg`). The payload is content, tags in order,
//! source_path, provenance_agent, is_anchor, anchor_reason, valid_until,
//! meta.visibility and meta.team_id.

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::common::v1::ScopeProjectClass;
use yadgar_memory_db::pb::yadgar::memory::v1::Memory;

#[tokio::test]
async fn the_same_key_and_payload_replays_the_first_meta_and_writes_one_row() {
    let world = World::fresh("memory_db_idem_replay").await;
    let first = world.create_keyed(&s1(), c1(), "k1").await.expect("first");
    let second = world.create_keyed(&s1(), c1(), "k1").await.expect("replay");
    assert_eq!(
        first.meta, second.meta,
        "the replayed meta is identical, timestamps included"
    );
    assert_eq!(world.rows().await, 1);
}

#[tokio::test]
async fn the_same_key_with_other_content_or_reordered_tags_is_refused() {
    let world = World::fresh("memory_db_idem_differs").await;
    world.create_keyed(&s1(), c1(), "k1").await.expect("first");
    let other = Memory {
        content: "c2".into(),
        ..c1()
    };
    let status = world
        .create_keyed(&s1(), other, "k1")
        .await
        .expect_err("c2");
    assert_eq!(status.code(), Code::InvalidArgument);
    let reordered = Memory {
        tags: vec![T2.into(), T1.into()],
        ..c1()
    };
    let status = world
        .create_keyed(&s1(), reordered, "k1")
        .await
        .expect_err("[T2, T1]");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(world.rows().await, 1, "no second row exists");
}

#[tokio::test]
async fn an_empty_key_records_no_claim_and_writes_twice() {
    let world = World::fresh("memory_db_idem_empty").await;
    world.create_keyed(&s1(), c1(), "").await.expect("first");
    world.create_keyed(&s1(), c1(), "").await.expect("second");
    assert_eq!(world.rows().await, 2);
    let claims: i64 = sqlx::query_scalar("SELECT count(*) FROM memory_write")
        .fetch_one(&world.pool)
        .await
        .expect("count");
    assert_eq!(claims, 0);
}

#[tokio::test]
async fn a_key_of_256_characters_is_refused_and_255_is_accepted() {
    let world = World::fresh("memory_db_idem_key_bound").await;
    let status = world
        .create_keyed(&s1(), c1(), &"k".repeat(256))
        .await
        .expect_err("256 characters");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(world.rows().await, 0);
    // Characters, not bytes: 255 two-byte characters are accepted.
    world
        .create_keyed(&s1(), c1(), &"é".repeat(255))
        .await
        .expect("255 characters");
}

#[tokio::test]
async fn a_replay_keeps_the_first_visibility_when_the_class_changes() {
    let world = World::fresh("memory_db_idem_class").await;
    let first = world.create_keyed(&s1(), c1(), "k1").await.expect("first");
    let owned = scope(U1, P_A, ScopeProjectClass::Owned);
    let replay = world
        .create_keyed(&owned, c1(), "k1")
        .await
        .expect("replay");
    assert_eq!(first.meta, replay.meta);
    assert_eq!(world.rows().await, 1);
}

#[tokio::test]
async fn a_key_is_scoped_to_the_caller() {
    let world = World::fresh("memory_db_idem_scoped").await;
    world.create_keyed(&s1(), c1(), "k1").await.expect("u1");
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    world
        .create_keyed(&u2, c1(), "k1")
        .await
        .expect("u2's own k1");
    assert_eq!(world.rows().await, 2);
}

// ── UpdateMemory and DeleteMemory (M4) ────────────────────────────────────
// The update payload is id, expect_version, the mask paths sorted, and the
// value of each masked field; the delete payload is id and expect_version.

fn c2() -> Memory {
    Memory {
        content: "c2".into(),
        ..Default::default()
    }
}

async fn version(world: &World, id: &str) -> u64 {
    world
        .get(&s1(), id)
        .await
        .expect("get")
        .meta
        .expect("meta")
        .version
}

#[tokio::test]
async fn a_repeated_update_replays_and_bumps_the_version_once() {
    let world = World::fresh("memory_db_idem_update_replay").await;
    let id = world.created(&s1(), c1()).await;
    let first = world
        .update_keyed(&s1(), &id, 1, c2(), &["content"], "k2")
        .await
        .expect("first");
    let second = world
        .update_keyed(&s1(), &id, 1, c2(), &["content"], "k2")
        .await
        .expect("replay");
    assert_eq!(first, second, "the response is identical");
    assert_eq!(version(&world, &id).await, 2, "version rose once");
}

#[tokio::test]
async fn an_update_key_with_other_content_is_refused() {
    let world = World::fresh("memory_db_idem_update_differs").await;
    let id = world.created(&s1(), c1()).await;
    world
        .update_keyed(&s1(), &id, 1, c2(), &["content"], "k2")
        .await
        .expect("first");
    let other = Memory {
        content: "c3".into(),
        ..Default::default()
    };
    let status = world
        .update_keyed(&s1(), &id, 1, other, &["content"], "k2")
        .await
        .expect_err("c3 under k2");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(version(&world, &id).await, 2);
    assert_eq!(world.get(&s1(), &id).await.expect("get").content, "c2");
}

#[tokio::test]
async fn an_update_whose_mask_paths_are_reordered_replays() {
    let world = World::fresh("memory_db_idem_update_mask_order").await;
    let id = world.created(&s1(), c1()).await;
    let memory = Memory {
        content: "c2".into(),
        heat: 2.0,
        ..Default::default()
    };
    let first = world
        .update_keyed(&s1(), &id, 1, memory.clone(), &["content", "heat"], "k2")
        .await
        .expect("first");
    let second = world
        .update_keyed(&s1(), &id, 1, memory, &["heat", "content"], "k2")
        .await
        .expect("the paths are sorted");
    assert_eq!(first, second);
    assert_eq!(version(&world, &id).await, 2);
}

#[tokio::test]
async fn an_update_differing_only_in_an_unmasked_field_replays() {
    let world = World::fresh("memory_db_idem_update_unmasked").await;
    let id = world.created(&s1(), c1()).await;
    let first = world
        .update_keyed(&s1(), &id, 1, c2(), &["content"], "k2")
        .await
        .expect("first");
    let unmasked = Memory {
        source_path: Some("x.rs".into()),
        ..c2()
    };
    let second = world
        .update_keyed(&s1(), &id, 1, unmasked, &["content"], "k2")
        .await
        .expect("source_path is not masked, so not in the payload");
    assert_eq!(first, second);
}

#[tokio::test]
async fn a_create_key_reused_for_an_update_is_refused() {
    let world = World::fresh("memory_db_idem_update_other_rpc").await;
    let id = world
        .create_keyed(&s1(), c1(), "k3")
        .await
        .expect("create")
        .meta
        .expect("meta")
        .id;
    let status = world
        .update_keyed(&s1(), &id, 1, c2(), &["content"], "k3")
        .await
        .expect_err("k3 belongs to CreateMemory");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(version(&world, &id).await, 1);
    // And a delete key is not an update key, either way round.
    world
        .delete_keyed(&s1(), &id, 1, "k5")
        .await
        .expect("delete");
    let status = world
        .update_keyed(&s1(), &id, 2, c2(), &["content"], "k5")
        .await
        .expect_err("k5 belongs to DeleteMemory");
    assert_eq!(status.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn a_repeated_delete_replays_ok() {
    let world = World::fresh("memory_db_idem_delete_replay").await;
    let id = world.created(&s1(), c1()).await;
    world
        .delete_keyed(&s1(), &id, 1, "k4")
        .await
        .expect("first");
    world
        .delete_keyed(&s1(), &id, 1, "k4")
        .await
        .expect("the repeat answers OK");
    // A fresh key on the same tombstone is the CAS refusal, not OK.
    assert_eq!(
        world.delete(&s1(), &id, 1).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    // The same key for another id is another payload.
    let other = world.created(&s1(), c1()).await;
    assert_eq!(
        world
            .delete_keyed(&s1(), &other, 1, "k4")
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
}

#[tokio::test]
async fn a_refused_update_records_no_claim() {
    let world = World::fresh("memory_db_idem_update_refused").await;
    let id = world.created(&s1(), c1()).await;
    let status = world
        .update_keyed(&s1(), &id, 7, c2(), &["content"], "k6")
        .await
        .expect_err("stale");
    assert_eq!(status.code(), Code::FailedPrecondition);
    let claims: i64 = sqlx::query_scalar("SELECT count(*) FROM memory_write WHERE idem_key = 'k6'")
        .fetch_one(&world.pool)
        .await
        .expect("count");
    assert_eq!(claims, 0, "the claim rolled back with the refusal");
}

/// Rows in `memory_write` for `key`, whatever their state.
async fn claims_for(world: &World, key: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM memory_write WHERE idem_key = $1")
        .bind(key)
        .fetch_one(&world.pool)
        .await
        .expect("count")
}

/// A refused write rolls its claim back. `DeleteMemoryResponse {}` encodes
/// to no bytes, so a claim committed with the refusal would replay as OK on
/// the next same-key try: the retry must refuse again, and no claim exists.
#[tokio::test]
async fn a_stale_delete_records_no_claim_and_its_retry_still_refuses() {
    let world = World::fresh("memory_db_idem_delete_stale_claim").await;
    let id = world.created(&s1(), c1()).await;
    for _ in 0..2 {
        let status = world
            .delete_keyed(&s1(), &id, 7, "k7")
            .await
            .expect_err("stale");
        assert_eq!(status.code(), Code::FailedPrecondition);
    }
    assert_eq!(claims_for(&world, "k7").await, 0);
    assert!(!world.is_tombstoned(&id).await, "the row is alive");
}

#[tokio::test]
async fn a_delete_past_i64_records_no_claim_and_its_retry_still_refuses() {
    let world = World::fresh("memory_db_idem_delete_u64_claim").await;
    let id = world.created(&s1(), c1()).await;
    for _ in 0..2 {
        let status = world
            .delete_keyed(&s1(), &id, u64::MAX, "k8")
            .await
            .expect_err("no row is at that version");
        assert_eq!(status.code(), Code::FailedPrecondition);
    }
    assert_eq!(claims_for(&world, "k8").await, 0);
    assert!(!world.is_tombstoned(&id).await);
}

#[tokio::test]
async fn an_update_past_i64_records_no_claim_and_its_retry_still_refuses() {
    let world = World::fresh("memory_db_idem_update_u64_claim").await;
    let id = world.created(&s1(), c1()).await;
    for _ in 0..2 {
        let status = world
            .update_keyed(&s1(), &id, u64::MAX, c2(), &["content"], "k9")
            .await
            .expect_err("no row is at that version");
        assert_eq!(status.code(), Code::FailedPrecondition);
    }
    assert_eq!(claims_for(&world, "k9").await, 0);
    assert_eq!(version(&world, &id).await, 1);
}
