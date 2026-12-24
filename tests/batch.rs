//! `BatchGetMemories`: sparse, matched by id, capped at 500 ids, and bounded
//! at 4,194,304 encoded bytes (D56).

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::memory::v1::Memory;

#[tokio::test]
async fn a_batch_returns_the_found_ids_only_and_ok() {
    let world = World::fresh("memory_db_batch_sparse").await;
    let r1 = world.created(&s1(), c1()).await;
    let _r2 = world.created(&s1(), c1()).await;
    let r3 = world.created(&s1(), c1()).await;
    let got = world
        .batch(
            &s1(),
            &[r3.clone(), "yadgar:memory:missing".into(), r1.clone()],
        )
        .await
        .expect("OK");
    let mut ids: Vec<String> = got.into_iter().map(|m| m.meta.expect("meta").id).collect();
    ids.sort();
    let mut want = vec![r1, r3];
    want.sort();
    assert_eq!(ids, want);
}

#[tokio::test]
async fn a_repeated_id_is_returned_once() {
    let world = World::fresh("memory_db_batch_repeat").await;
    let r1 = world.created(&s1(), c1()).await;
    let got = world.batch(&s1(), &[r1.clone(), r1]).await.expect("OK");
    assert_eq!(got.len(), 1);
}

#[tokio::test]
async fn an_empty_batch_is_an_empty_answer() {
    let world = World::fresh("memory_db_batch_empty").await;
    assert!(world.batch(&s1(), &[]).await.expect("OK").is_empty());
}

#[tokio::test]
async fn five_hundred_and_one_ids_are_refused_and_five_hundred_are_read() {
    let world = World::fresh("memory_db_batch_cap").await;
    let ids: Vec<String> = (0..501).map(|i| format!("yadgar:memory:{i}")).collect();
    let status = world.batch(&s1(), &ids).await.expect_err("501");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("501"), "{status:?}");
    world
        .batch(&s1(), &ids[..500])
        .await
        .expect("500 is allowed");
}

#[tokio::test]
async fn three_records_of_3_000_000_bytes_are_resource_exhausted_naming_1_of_3() {
    let world = World::fresh("memory_db_batch_bytes").await;
    let big = || Memory {
        content: "x".repeat(3_000_000),
        ..c1()
    };
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(world.created(&s1(), big()).await);
    }
    let status = world.batch(&s1(), &ids).await.expect_err("9 MB");
    assert_eq!(status.code(), Code::ResourceExhausted);
    assert!(status.message().contains("1 of 3"), "{status:?}");
    world
        .batch(&s1(), &ids[..1])
        .await
        .expect("one record fits");
}
