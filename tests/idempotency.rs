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
