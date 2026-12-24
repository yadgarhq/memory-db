//! `ListMemories`: summaries, never content (D48), keyset on id, 50 by
//! default and 500 at most, and a negative page size refused.

mod support;

use support::memory::*;
use support::World;
use tonic::Code;

#[tokio::test]
async fn a_page_of_two_then_the_rest_in_id_order() {
    let world = World::fresh("memory_db_list_pages").await;
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(world.created(&s1(), c1()).await);
    }
    ids.sort();
    let first = world.list(&s1(), 2, "").await.expect("page 1");
    let got: Vec<&str> = first.memories.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(got, vec![ids[0].as_str(), ids[1].as_str()]);
    assert!(!first.next_page_token.is_empty());
    let second = world
        .list(&s1(), 2, &first.next_page_token)
        .await
        .expect("page 2");
    let got: Vec<&str> = second.memories.iter().map(|m| m.id.as_str()).collect();
    assert_eq!(got, vec![ids[2].as_str()]);
    assert!(second.next_page_token.is_empty());
    let summary = &first.memories[0];
    assert_eq!(summary.version, 1);
    assert_eq!(summary.tags, vec![T1.to_string(), T2.to_string()]);
    assert!(summary.updated_at.is_some());
}

#[tokio::test]
async fn six_hundred_records_page_at_50_by_default_and_500_at_most() {
    let world = World::fresh("memory_db_list_bounds").await;
    sqlx::query(
        "INSERT INTO memory (id, version, project_id, owner_user_id, visibility, created_by,
                             updated_by, created_at, updated_at, content)
         SELECT 'yadgar:memory:' || lpad(g::text, 36, '0'), 1, $1, $2, 1, $2, $2, now(), now(), 'c'
         FROM generate_series(1, 600) g",
    )
    .bind(P_A)
    .bind(U1)
    .execute(&world.pool)
    .await
    .expect("seed");
    assert_eq!(
        world.list(&s1(), 0, "").await.expect("0").memories.len(),
        50
    );
    assert_eq!(
        world
            .list(&s1(), 1000, "")
            .await
            .expect("1000")
            .memories
            .len(),
        500
    );
}

#[tokio::test]
async fn a_negative_page_size_is_refused() {
    let world = World::fresh("memory_db_list_negative").await;
    let status = world.list(&s1(), -1, "").await.expect_err("-1");
    assert_eq!(status.code(), Code::InvalidArgument);
}
