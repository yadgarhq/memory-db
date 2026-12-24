//! MQ8 (b), ADR-1637: a memory whose `valid_until` has passed is hidden from
//! every read, exactly as a deleted one.

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::memory::v1::Memory;

fn until(offset_secs: i64) -> Memory {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64;
    Memory {
        valid_until: Some(prost_types::Timestamp {
            seconds: now + offset_secs,
            nanos: 0,
        }),
        ..c1()
    }
}

#[tokio::test]
async fn a_record_past_valid_until_is_hidden_from_all_three_reads() {
    let world = World::fresh("memory_db_expiry_past").await;
    let id = world.created(&s1(), until(-86_400)).await;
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
async fn a_record_reads_until_its_valid_until_passes() {
    let world = World::fresh("memory_db_expiry_future").await;
    let id = world.created(&s1(), until(3_600)).await;
    world.get(&s1(), &id).await.expect("an hour left");
    assert_eq!(
        world.list(&s1(), 0, "").await.expect("list").memories.len(),
        1
    );
    world
        .set(&id, "valid_until = now() - INTERVAL '1 second'")
        .await;
    assert_eq!(
        world.get(&s1(), &id).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn expiry_holds_whichever_arm_would_reach_the_row() {
    let world = World::fresh("memory_db_expiry_arms").await;
    let id = world.created(&s1(), until(-1)).await;
    // The owner, through ADR-0522's arm, and u2 through the PROJECT arm.
    let u2 = scope(
        U2,
        P_A,
        yadgar_memory_db::pb::yadgar::common::v1::ScopeProjectClass::Org,
    );
    for s in [s1(), u2] {
        assert_eq!(world.get(&s, &id).await.unwrap_err().code(), Code::NotFound);
    }
}
