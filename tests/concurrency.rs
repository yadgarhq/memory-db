//! D8's compare-and-set under contention: 50 concurrent `UpdateMemory` calls
//! at `expect_version` 1, distinct keys. Under READ COMMITTED the conditional
//! `UPDATE ... WHERE version = $n` re-checks the version once the row lock
//! is granted, so exactly one matches.

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::memory::v1::Memory;

/// More than one connection, so the updates truly race at the engine rather
/// than queue at the pool, and fewer than 50, so the pool queue is exercised
/// too. The fixture's acquire timeout is sqlx's own (30 s), far above what
/// 50 one-row updates take.
const POOL: u32 = 8;

#[tokio::test]
async fn fifty_concurrent_updates_at_version_1_one_wins() {
    let world = std::sync::Arc::new(World::with_pool_size("memory_db_concurrency_cas", POOL).await);
    let id = world.created(&s1(), c1()).await;
    let mut handles = Vec::new();
    for i in 0..50 {
        let world = world.clone();
        let id = id.clone();
        handles.push(tokio::spawn(async move {
            world
                .update(
                    &s1(),
                    &id,
                    1,
                    Memory {
                        content: format!("c{i}"),
                        ..Default::default()
                    },
                    &["content"],
                )
                .await
        }));
    }
    let (mut ok, mut refused, mut other) = (0, 0, Vec::new());
    for h in handles {
        match h.await.expect("join") {
            Ok(_) => ok += 1,
            Err(s) if s.code() == Code::FailedPrecondition => refused += 1,
            Err(s) => other.push(s),
        }
    }
    assert!(
        other.is_empty(),
        "no ABORTED, UNAVAILABLE or INTERNAL: {other:?}"
    );
    assert_eq!((ok, refused), (1, 49));
    let after = world.get(&s1(), &id).await.expect("get");
    assert_eq!(after.meta.expect("meta").version, 2);
}

#[tokio::test]
async fn concurrent_deletes_at_version_1_one_wins() {
    let world =
        std::sync::Arc::new(World::with_pool_size("memory_db_concurrency_delete", POOL).await);
    let id = world.created(&s1(), c1()).await;
    let mut handles = Vec::new();
    for _ in 0..20 {
        let world = world.clone();
        let id = id.clone();
        handles.push(tokio::spawn(
            async move { world.delete(&s1(), &id, 1).await },
        ));
    }
    let mut codes = Vec::new();
    for h in handles {
        codes.push(h.await.expect("join").err().map(|s| s.code()));
    }
    assert_eq!(codes.iter().filter(|c| c.is_none()).count(), 1);
    assert_eq!(
        codes
            .iter()
            .filter(|c| **c == Some(Code::FailedPrecondition))
            .count(),
        19
    );
}
