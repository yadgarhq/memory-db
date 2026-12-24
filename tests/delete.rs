//! `DeleteMemory` (plan M4): soft, owner only, with `expect_version`.

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::common::v1::{ScopeProjectClass, Visibility};
use yadgar_memory_db::pb::yadgar::memory::v1::Memory;

#[tokio::test]
async fn a_team_member_who_is_not_the_owner_cannot_delete() {
    let world = World::fresh("memory_db_delete_team").await;
    let id = world
        .created(&s1(), with_visibility(c1(), Visibility::Team, "t1"))
        .await;
    let before = world.row_text(&id).await;
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    assert_eq!(u2.team_ids, vec!["t1".to_string()], "u2 is in t1");
    world.get(&u2, &id).await.expect("u2 reads the TEAM record");
    let status = world.delete(&u2, &id, 1).await.expect_err("not the owner");
    assert_eq!(status.code(), Code::FailedPrecondition);
    let (_, missing) = world.missing_id_refusal(&u2).await;
    assert_eq!(status.message(), missing);
    assert_eq!(world.row_text(&id).await, before, "the row is unchanged");
}

#[tokio::test]
async fn the_owner_deletes_at_the_current_version_and_the_row_is_tombstoned() {
    let world = World::fresh("memory_db_delete_owner").await;
    let id = world.created(&s1(), c1()).await;
    for v in [1, 2] {
        world
            .update(
                &s1(),
                &id,
                v,
                Memory {
                    content: format!("c{}", v + 1),
                    ..Default::default()
                },
                &["content"],
            )
            .await
            .expect("update");
    }
    assert_eq!(
        world
            .get(&s1(), &id)
            .await
            .expect("get")
            .meta
            .unwrap()
            .version,
        3
    );
    world.delete(&s1(), &id, 3).await.expect("delete at 3");
    assert_eq!(
        world.get(&s1(), &id).await.unwrap_err().code(),
        Code::NotFound
    );
    assert!(world.is_tombstoned(&id).await, "deleted_at is set");
    assert_eq!(world.rows().await, 1, "soft: the row stays");
}

#[tokio::test]
async fn a_stale_delete_is_refused_with_the_missing_id_text() {
    let world = World::fresh("memory_db_delete_stale").await;
    let id = world.created(&s1(), c1()).await;
    world
        .update(
            &s1(),
            &id,
            1,
            Memory {
                content: "c2".into(),
                ..Default::default()
            },
            &["content"],
        )
        .await
        .expect("to version 2");
    let before = world.row_text(&id).await;
    let status = world.delete(&s1(), &id, 1).await.expect_err("stale");
    assert_eq!(status.code(), Code::FailedPrecondition);
    let (update_missing, missing) = world.missing_id_refusal(&s1()).await;
    assert_eq!(status.message(), missing);
    assert_eq!(update_missing, missing, "one text for both write RPCs");
    assert_eq!(world.row_text(&id).await, before);
}

#[tokio::test]
async fn a_private_record_is_not_deletable_by_another_user() {
    let world = World::fresh("memory_db_delete_private").await;
    let id = world
        .created(&s1(), with_visibility(c1(), Visibility::Private, ""))
        .await;
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    let status = world.delete(&u2, &id, 1).await.expect_err("not the owner");
    assert_eq!(status.code(), Code::FailedPrecondition);
    assert!(!world.is_tombstoned(&id).await);
}
