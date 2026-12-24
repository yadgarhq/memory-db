//! `GetMemory`: a deleted, out-of-reach or unknown id is `NOT_FOUND`.

mod support;

use support::memory::*;
use support::World;
use tonic::Code;

#[tokio::test]
async fn an_unknown_id_is_not_found() {
    let world = World::fresh("memory_db_read_unknown").await;
    let status = world
        .get(&s1(), "yadgar:memory:none")
        .await
        .expect_err("unknown");
    assert_eq!(status.code(), Code::NotFound);
}

#[tokio::test]
async fn a_soft_deleted_record_is_not_found_for_its_owner() {
    let world = World::fresh("memory_db_read_deleted").await;
    let id = world.created(&s1(), c1()).await;
    world.set(&id, "deleted_at = now()").await;
    assert_eq!(
        world.get(&s1(), &id).await.unwrap_err().code(),
        Code::NotFound
    );
    assert!(world.batch(&s1(), &[id]).await.expect("batch").is_empty());
    assert!(world
        .list(&s1(), 0, "")
        .await
        .expect("list")
        .memories
        .is_empty());
}

#[tokio::test]
async fn a_record_in_another_project_is_not_found_even_for_its_owner() {
    let world = World::fresh("memory_db_read_other_project").await;
    let id = world.created(&s1(), c1()).await;
    let elsewhere = scope(
        U1,
        P_B,
        yadgar_memory_db::pb::yadgar::common::v1::ScopeProjectClass::Org,
    );
    assert_eq!(
        world.get(&elsewhere, &id).await.unwrap_err().code(),
        Code::NotFound
    );
}
