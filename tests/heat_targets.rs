//! `ListHeatTargets` (plan M26, MO15 (a), MO16 (a), MO19, ADR-1842): the live
//! rows of every owner, keyset-paged on id, admitted from `memory`'s client
//! certificate name only.
//!
//! Every criterion of § M26 has a test here. The gate tests drive
//! `list_heat_targets_as` with the name a handshake would have produced; one
//! test goes through the trait method, which reads the name off the request,
//! with a request that carries no certificate.

mod support;

use std::collections::HashSet;

use support::memory::*;
use support::World;
use tonic::{Code, Request, Status};
use yadgar_memory_db::caller::MEMORY_CALLER;
use yadgar_memory_db::pb::yadgar::common::v1::{Idempotency, Scope, ScopeProjectClass, Visibility};
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;

/// A request whose `Scope` names no user: telemetry only (MO16).
fn request(page_size: i32, page_token: &str) -> ListHeatTargetsRequest {
    ListHeatTargetsRequest {
        scope: Some(Scope {
            request_id: "r-heat".into(),
            ..Default::default()
        }),
        page_size,
        page_token: page_token.into(),
    }
}

async fn page_as(
    world: &World,
    caller: Option<&str>,
    page_size: i32,
    page_token: &str,
) -> Result<ListHeatTargetsResponse, Status> {
    world
        .db
        .list_heat_targets_as(caller, Request::new(request(page_size, page_token)))
        .await
        .map(|r| r.into_inner())
}

async fn page(
    world: &World,
    page_size: i32,
    page_token: &str,
) -> Result<ListHeatTargetsResponse, Status> {
    page_as(world, Some(MEMORY_CALLER), page_size, page_token).await
}

/// Every target, following `next_page_token` to the end, with the page sizes.
async fn all_pages(world: &World, page_size: i32) -> (Vec<HeatTarget>, Vec<usize>) {
    let (mut targets, mut sizes, mut token) = (Vec::new(), Vec::new(), String::new());
    loop {
        let answer = page(world, page_size, &token).await.expect("page");
        sizes.push(answer.targets.len());
        targets.extend(answer.targets);
        if answer.next_page_token.is_empty() {
            return (targets, sizes);
        }
        token = answer.next_page_token;
    }
}

/// Insert `n` live PRIVATE rows of `u1` in `P_A` past the service, in one
/// statement, and return their ids in ascending order.
async fn bulk(world: &World, n: usize) -> Vec<String> {
    let mut ids: Vec<String> = (0..n)
        .map(|_| format!("yadgar:memory:{}", uuid::Uuid::now_v7()))
        .collect();
    ids.sort();
    sqlx::query(
        "INSERT INTO memory (id, version, project_id, owner_user_id, visibility, created_by,
                             updated_by, created_at, updated_at, content)
         SELECT id, 1, $2, $3, $4, $3, $3, now(), now(), 'bulk'
         FROM UNNEST($1::text[]) AS t(id)",
    )
    .bind(&ids)
    .bind(P_A)
    .bind(U1)
    .bind(Visibility::Private as i16)
    .execute(&world.pool)
    .await
    .expect("bulk insert");
    ids
}

/// The stored heat, version and `updated_at` (µs) of every row, by id.
async fn snapshot(world: &World) -> Vec<(String, f64, i64, i64)> {
    sqlx::query_as(
        "SELECT id, heat, version, (EXTRACT(EPOCH FROM updated_at) * 1000000)::BIGINT
         FROM memory ORDER BY id",
    )
    .fetch_all(&world.pool)
    .await
    .expect("snapshot")
}

async fn claims(world: &World) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM memory_write")
        .fetch_one(&world.pool)
        .await
        .expect("claims")
}

/// `u1` and `u2`, each in `acme/a`, `beta/b` and no project, PRIVATE and
/// TEAM: twelve rows, returned with the owner and project each was made with.
async fn twelve(world: &World) -> Vec<(String, String, String)> {
    let mut made = Vec::new();
    for user in [U1, U2] {
        for (project, class) in [
            (P_A, ScopeProjectClass::Org),
            (P_B, ScopeProjectClass::Org),
            ("", ScopeProjectClass::Unspecified),
        ] {
            let s = scope(user, project, class);
            for memory in [
                with_visibility(c1(), Visibility::Private, ""),
                with_visibility(c1(), Visibility::Team, "t1"),
            ] {
                let id = world.created(&s, memory).await;
                made.push((id, user.to_string(), project.to_string()));
            }
        }
    }
    made.sort();
    made
}

#[tokio::test]
async fn every_owner_and_project_is_returned_private_included() {
    let world = World::fresh("memory_db_ht_every_owner").await;
    let made = twelve(&world).await;

    let (targets, _) = all_pages(&world, 0).await;
    let got: Vec<(String, String, String)> = targets
        .iter()
        .map(|t| {
            let s = t.scope.as_ref().expect("scope");
            (t.id.clone(), s.user_id.clone(), s.project_id.clone())
        })
        .collect();
    assert_eq!(got, made);
}

#[tokio::test]
async fn a_deleted_and_an_expired_row_are_not_returned() {
    let world = World::fresh("memory_db_ht_live_only").await;
    let live = world.created(&s1(), c1()).await;
    let deleted = world.created(&s1(), c1()).await;
    let expired = world.created(&s1(), c1()).await;
    world.delete(&s1(), &deleted, 1).await.expect("delete");
    world
        .set(&expired, "valid_until = now() - INTERVAL '1 second'")
        .await;

    let (targets, _) = all_pages(&world, 0).await;
    let ids: Vec<&str> = targets.iter().map(|t| t.id.as_str()).collect();
    assert_eq!(ids, vec![live.as_str()]);
}

#[tokio::test]
async fn the_scope_holds_the_owner_and_the_project_and_nothing_else() {
    let world = World::fresh("memory_db_ht_scope_shape").await;
    let made = twelve(&world).await;

    let (targets, _) = all_pages(&world, 0).await;
    assert_eq!(targets.len(), made.len());
    for (target, (id, user, project)) in targets.iter().zip(&made) {
        assert_eq!(&target.id, id);
        assert_eq!(
            target.scope,
            Some(Scope {
                user_id: user.clone(),
                project_id: project.clone(),
                ..Default::default()
            }),
            "{id}"
        );
    }
}

#[tokio::test]
async fn adjust_heat_with_a_returned_scope_reaches_its_row() {
    let world = World::fresh("memory_db_ht_reach").await;
    twelve(&world).await;

    let (targets, _) = all_pages(&world, 0).await;
    assert!(
        targets
            .iter()
            .any(|t| t.scope.as_ref().is_some_and(|s| s.project_id.is_empty())),
        "a row with no project is among them"
    );
    for target in &targets {
        let answer = world
            .db
            .adjust_heat(Request::new(AdjustHeatRequest {
                idempotency: Some(Idempotency { key: fresh_key() }),
                scope: target.scope.clone(),
                id: target.id.clone(),
                decay: 0.5,
                delta: 0.0,
            }))
            .await;
        assert!(answer.is_ok(), "{}: {answer:?}", target.id);
    }
}

#[tokio::test]
async fn pages_of_500_over_1201_rows_hold_500_500_and_201_in_id_order() {
    let world = World::fresh("memory_db_ht_paging").await;
    let ids = bulk(&world, 1_201).await;

    let (targets, sizes) = all_pages(&world, 500).await;
    assert_eq!(sizes, vec![500, 500, 201]);
    let got: Vec<String> = targets.into_iter().map(|t| t.id).collect();
    assert_eq!(got.iter().collect::<HashSet<_>>().len(), got.len());
    assert_eq!(got, ids, "every id once, ascending");
}

#[tokio::test]
async fn page_size_bounds_and_an_unreadable_token() {
    let world = World::fresh("memory_db_ht_bounds").await;
    bulk(&world, 1_100).await;

    let zero = page(&world, 0, "").await.expect("0");
    assert_eq!(zero.targets.len(), 500);
    let big = page(&world, 5_000, "").await.expect("5,000");
    assert_eq!(big.targets.len(), 1_000);
    assert_eq!(
        page(&world, -1, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    for token in [
        "not-a-token",
        "yadgar:memory:not-a-uuid",
        "yadgar:task:0192f3c1-8a4e-7c2d-9b11-00000000000a",
        "yadgar:memory:0192F3C1-8A4E-7C2D-9B11-00000000000A",
        "yadgar:memory:0192f3c1-8a4e-7c2d-9b11-00000000000a\0",
    ] {
        assert_eq!(
            page(&world, 0, token).await.unwrap_err().code(),
            Code::InvalidArgument,
            "{token:?}"
        );
    }
}

#[tokio::test]
async fn any_other_caller_or_none_is_refused_before_a_row_is_read() {
    // One connection, held for the whole test: a call that reached the pool
    // would answer the acquire ceiling, never PERMISSION_DENIED.
    let world =
        World::exhaustible("memory_db_ht_gate", std::time::Duration::from_millis(200)).await;
    let _held = world.pool.acquire().await.expect("hold the pool");
    let _held2 = world.pool.acquire().await.expect("hold the pool");

    for caller in [
        None,
        Some("memory"),
        Some("heat-caller"),
        Some("gateway-caller"),
        Some("MEMORY-CALLER"),
        Some("memory-caller "),
    ] {
        let status = page_as(&world, caller, 0, "").await.unwrap_err();
        assert_eq!(
            status.code(),
            Code::PermissionDenied,
            "{caller:?}: {status:?}"
        );
    }
    // The gate is first: a bad page size is still PERMISSION_DENIED.
    assert_eq!(
        page_as(&world, Some("heat-caller"), -1, "garbage")
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
}

#[tokio::test]
async fn the_trait_method_refuses_a_request_with_no_certificate() {
    let world = World::fresh("memory_db_ht_no_cert").await;
    world.created(&s1(), c1()).await;
    let status = world
        .db
        .list_heat_targets(Request::new(request(0, "")))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
}

#[tokio::test]
async fn a_pass_writes_nothing() {
    let world = World::fresh("memory_db_ht_read_only").await;
    twelve(&world).await;
    bulk(&world, 30).await;
    let (before, claims_before) = (snapshot(&world).await, claims(&world).await);

    let (targets, _) = all_pages(&world, 7).await;
    assert_eq!(targets.len(), 42);
    assert_eq!(snapshot(&world).await, before);
    assert_eq!(claims(&world).await, claims_before);
}

#[tokio::test]
async fn an_empty_table_answers_one_empty_page() {
    let world = World::fresh("memory_db_ht_empty").await;
    let answer = page(&world, 0, "").await.expect("empty");
    assert!(answer.targets.is_empty());
    assert!(answer.next_page_token.is_empty());
}

#[tokio::test]
async fn the_page_query_reads_the_key_range_and_sorts_nothing() {
    let world = World::fresh("memory_db_ht_explain").await;
    let ids = bulk(&world, 10_000).await;
    sqlx::query("ANALYZE memory")
        .execute(&world.pool)
        .await
        .expect("analyze");

    for token in [None, Some(ids[4_999].as_str())] {
        let plan = yadgar_memory_db::heat_targets::explain(&world.pool, token, 500)
            .await
            .expect("explain");
        let text = plan;
        assert!(!text.contains("Sort"), "{token:?}: {text}");
        assert!(!text.contains("Seq Scan"), "{token:?}: {text}");
        assert!(
            text.contains("Index Scan using memory_pkey"),
            "{token:?}: {text}"
        );
        if token.is_some() {
            assert!(text.contains("Index Cond: ((id)::text > "), "{text}");
        }
    }
}
