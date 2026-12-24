//! ADR-1019: the caller's deadline bounds this module's pool acquire. With
//! every connection held, a call carrying `grpc-timeout` answers
//! `DEADLINE_EXCEEDED` from memory-db itself, inside the caller's time, and
//! not `UNAVAILABLE` after the pool's own ceiling.

mod support;

use std::time::{Duration, Instant};

use support::memory::*;
use support::World;
use tonic::{Code, Request};
use yadgar_memory_db::pb::yadgar::common::v1::Idempotency;
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;

/// Far above the caller's deadline, so an answer in time can only have come
/// from the deadline.
const CEILING: Duration = Duration::from_secs(10);
const CALLER: Duration = Duration::from_secs(1);
const MARGIN: Duration = Duration::from_millis(500);

fn timed<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(CALLER);
    request
}

#[tokio::test]
async fn with_every_connection_held_get_and_create_answer_deadline_exceeded_in_time() {
    let world = World::exhaustible("memory_db_deadline_acquire", CEILING).await;
    let id = world.created(&s1(), c1()).await;
    let held = (
        world.pool.acquire().await.expect("first"),
        world.pool.acquire().await.expect("second"),
    );

    let mut seen = Vec::new();
    macro_rules! run {
        ($rpc:literal, $call:expr) => {{
            let started = Instant::now();
            let status = $call
                .await
                .expect_err(concat!($rpc, " answered with the pool held"));
            seen.push(($rpc, status, started.elapsed()));
        }};
    }
    run!(
        "GetMemory",
        world.db.get_memory(timed(GetMemoryRequest {
            scope: Some(s1()),
            id: id.clone(),
        }))
    );
    run!(
        "CreateMemory",
        world.db.create_memory(timed(CreateMemoryRequest {
            idempotency: Some(Idempotency { key: "k".into() }),
            scope: Some(s1()),
            memory: Some(c1()),
        }))
    );
    run!(
        "BatchGetMemories",
        world.db.batch_get_memories(timed(BatchGetMemoriesRequest {
            scope: Some(s1()),
            ids: vec![id],
        }))
    );
    run!(
        "ListMemories",
        world.db.list_memories(timed(ListMemoriesRequest {
            scope: Some(s1()),
            ..Default::default()
        }))
    );
    drop(held);

    for (rpc, status, took) in seen {
        assert_eq!(status.code(), Code::DeadlineExceeded, "{rpc}: {status:?}");
        assert!(took < CALLER + MARGIN, "{rpc} took {took:?}");
    }
    assert_eq!(world.rows().await, 1, "the timed-out create wrote nothing");
}

#[tokio::test]
async fn without_a_deadline_the_call_waits_for_a_free_connection() {
    let world = World::exhaustible("memory_db_deadline_none", CEILING).await;
    let id = world.created(&s1(), c1()).await;
    let first = world.pool.acquire().await.expect("first");
    let second = world.pool.acquire().await.expect("second");
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(first);
        second
    });
    world
        .get(&s1(), &id)
        .await
        .expect("answered once a connection is free");
    drop(release.await.expect("join"));
}
