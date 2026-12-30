//! The graph outbox (plan M29, MO8 (c), yaadgaar #1127): migration 12's
//! `memory_graph_outbox`, the row each write's transaction adds, and
//! `ListGraphOutbox` and `AckGraphOutbox` behind the caller gate (MO16 (a)).
//!
//! Every criterion of § M29 that needs an engine has a test here; the
//! migration's own shape is in `tests/migration.rs` and its digest in
//! `tests/migrations_frozen.rs`. The gate tests drive the `_as` methods with
//! the name a handshake would have produced; one test goes through each trait
//! method with a request that carries no certificate.

mod support;

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use prost::Message as _;
use sqlx::postgres::PgConnectOptions;
use sqlx::ConnectOptions;
use support::memory::*;
use support::World;
use tokio::sync::Barrier;
use tonic::{Code, Request, Status};
use yadgar_memory_db::caller::MEMORY_CALLER;
use yadgar_memory_db::embedding::VECTOR_WIDTH;
use yadgar_memory_db::pb::yadgar::common::v1::{Idempotency, Meta, Scope, ScopeProjectClass};
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;

const INDEX: i16 = 1;
const FORGET: i16 = 2;
const CHECKPOINT: &str = "1111111111111111111111111111111111111111111111111111111111111111";

/// A `Scope` that names no user: telemetry only (MO16).
fn telemetry() -> Option<Scope> {
    Some(Scope {
        request_id: "r-outbox".into(),
        ..Default::default()
    })
}

/// One outbox row as stored, read past the service.
#[derive(Debug, Clone, PartialEq)]
struct Stored {
    memory_id: String,
    version: i64,
    kind: i16,
    meta: Meta,
    content: Option<String>,
    tags: Option<Vec<String>>,
}

/// `memory_id`, `version`, `kind`, `meta`, `content` and `tags` as text.
type RawRow = (String, i64, i16, Vec<u8>, Option<String>, Option<String>);

async fn outbox(world: &World) -> Vec<Stored> {
    let rows: Vec<RawRow> = sqlx::query_as(
        "SELECT memory_id, version, kind, meta, content, tags::text \
         FROM memory_graph_outbox ORDER BY memory_id, version",
    )
    .fetch_all(&world.pool)
    .await
    .expect("outbox");
    rows.into_iter()
        .map(|(memory_id, version, kind, meta, content, tags)| Stored {
            memory_id,
            version,
            kind,
            meta: Meta::decode(meta.as_slice()).expect("meta is an encoded Meta"),
            content,
            tags: tags.map(|t| serde_json::from_str(&t).expect("tags are a JSON array")),
        })
        .collect()
}

async fn outbox_count(world: &World) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM memory_graph_outbox")
        .fetch_one(&world.pool)
        .await
        .expect("count")
}

async fn claims(world: &World) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM memory_write")
        .fetch_one(&world.pool)
        .await
        .expect("claims")
}

fn list_request(page_size: i32, page_token: &str) -> ListGraphOutboxRequest {
    ListGraphOutboxRequest {
        scope: telemetry(),
        page_size,
        page_token: page_token.into(),
    }
}

async fn list_as(
    world: &World,
    caller: Option<&str>,
    page_size: i32,
    page_token: &str,
) -> Result<ListGraphOutboxResponse, Status> {
    world
        .db
        .list_graph_outbox_as(caller, Request::new(list_request(page_size, page_token)))
        .await
        .map(|r| r.into_inner())
}

async fn list(
    world: &World,
    page_size: i32,
    page_token: &str,
) -> Result<ListGraphOutboxResponse, Status> {
    list_as(world, Some(MEMORY_CALLER), page_size, page_token).await
}

/// Every page, following `next_page_token` to the end.
///
/// A page that carries a token and no row, a token that does not move, or
/// more pages than rows fails here rather than looping: a drain that stalls
/// is a failed test, not a hung one.
async fn pages(world: &World, page_size: i32) -> Vec<ListGraphOutboxResponse> {
    let total = outbox_count(world).await as usize;
    let (mut pages, mut token) = (Vec::<ListGraphOutboxResponse>::new(), String::new());
    loop {
        let answer = list(world, page_size, &token).await.expect("page");
        let next = answer.next_page_token.clone();
        pages.push(answer);
        if next.is_empty() {
            return pages;
        }
        assert!(
            !pages.last().expect("a page").rows.is_empty(),
            "a page with a next_page_token holds no row: the drain stalls"
        );
        assert_ne!(next, token, "the next_page_token did not move");
        assert!(pages.len() <= total, "more pages than rows");
        token = next;
    }
}

/// Every row, following `next_page_token` to the end, with the page sizes.
async fn all_pages(world: &World, page_size: i32) -> (Vec<GraphOutboxRow>, Vec<usize>) {
    let pages = pages(world, page_size).await;
    let sizes = pages.iter().map(|p| p.rows.len()).collect();
    (pages.into_iter().flat_map(|p| p.rows).collect(), sizes)
}

/// One INDEX row per entry of `bytes`, past the service, the `n`th row's
/// content `bytes[n]` long. Returns the keys in ascending order.
async fn sized(world: &World, bytes: &[i32]) -> Vec<(String, i64)> {
    let mut ids: Vec<String> = bytes
        .iter()
        .map(|_| format!("yadgar:memory:{}", uuid::Uuid::now_v7()))
        .collect();
    ids.sort();
    sqlx::query(
        "INSERT INTO memory_graph_outbox (memory_id, version, kind, meta, content, tags)
         SELECT m, 1, 1, $3, repeat('x', n), '[\"yadgar:tag:a\"]'::jsonb
         FROM UNNEST($1::text[], $2::int[]) AS t(m, n)",
    )
    .bind(&ids)
    .bind(bytes)
    .bind(Meta::default().encode_to_vec())
    .execute(&world.pool)
    .await
    .expect("sized outbox");
    ids.into_iter().map(|id| (id, 1)).collect()
}

/// The keys of `rows`, in the order they came.
fn keys_of(rows: &[GraphOutboxRow]) -> Vec<(String, i64)> {
    rows.iter()
        .map(|r| (r.memory_id.clone(), r.version as i64))
        .collect()
}

fn key(memory_id: &str, version: u64) -> OutboxKey {
    OutboxKey {
        memory_id: memory_id.into(),
        version,
    }
}

fn ack_request(keys: Vec<OutboxKey>) -> AckGraphOutboxRequest {
    AckGraphOutboxRequest {
        scope: telemetry(),
        keys,
    }
}

async fn ack_as(world: &World, caller: Option<&str>, keys: Vec<OutboxKey>) -> Result<(), Status> {
    world
        .db
        .ack_graph_outbox_as(caller, Request::new(ack_request(keys)))
        .await
        .map(|_| ())
}

async fn ack(world: &World, keys: Vec<OutboxKey>) -> Result<(), Status> {
    ack_as(world, Some(MEMORY_CALLER), keys).await
}

/// `n` outbox rows past the service: `n / 2` memories with versions 1 and 2,
/// and one more with version 1 when `n` is odd. Returns the keys in ascending
/// `(memory_id, version)` order.
async fn bulk(world: &World, n: usize) -> Vec<(String, i64)> {
    let mut ids: Vec<String> = (0..n.div_ceil(2))
        .map(|_| format!("yadgar:memory:{}", uuid::Uuid::now_v7()))
        .collect();
    ids.sort();
    let mut keys = Vec::with_capacity(n);
    for id in &ids {
        for version in 1..=2 {
            if keys.len() < n {
                keys.push((id.clone(), version));
            }
        }
    }
    let meta = Meta::default().encode_to_vec();
    let (memory_ids, versions): (Vec<String>, Vec<i64>) = keys.iter().cloned().unzip();
    sqlx::query(
        "INSERT INTO memory_graph_outbox (memory_id, version, kind, meta, content, tags)
         SELECT m, v, 1, $3, 'bulk', '[]'::jsonb FROM UNNEST($1::text[], $2::bigint[]) AS t(m, v)",
    )
    .bind(&memory_ids)
    .bind(&versions)
    .bind(&meta)
    .execute(&world.pool)
    .await
    .expect("bulk outbox");
    keys
}

/// Every `memory` row as text, every outbox row as text, and the claim count,
/// read past the service, for the read-only criteria.
async fn snapshot(world: &World) -> (Vec<String>, Vec<String>, i64) {
    let memory: Vec<String> =
        sqlx::query_scalar("SELECT row_to_json(m)::text FROM memory m ORDER BY id")
            .fetch_all(&world.pool)
            .await
            .expect("memory");
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT row_to_json(o)::text FROM memory_graph_outbox o ORDER BY memory_id, version",
    )
    .fetch_all(&world.pool)
    .await
    .expect("outbox");
    (memory, rows, claims(world).await)
}

fn content(text: &str) -> Memory {
    Memory {
        content: text.into(),
        ..Default::default()
    }
}

fn tags(tags: &[&str]) -> Memory {
    Memory {
        tags: tags.iter().map(|t| (*t).to_string()).collect(),
        ..Default::default()
    }
}

// ── the row each write's transaction adds ──────────────────────────────────

#[tokio::test]
async fn create_writes_one_index_row_with_the_snapshot_at_version_1() {
    let world = World::fresh("memory_db_go_create").await;
    let meta = world
        .create(&s1(), c1())
        .await
        .expect("create")
        .meta
        .expect("meta");

    let rows = outbox(&world).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = &rows[0];
    assert_eq!((row.memory_id.as_str(), row.version), (meta.id.as_str(), 1));
    assert_eq!(row.kind, INDEX);
    assert_eq!(row.meta, meta, "meta is the response's Meta");
    assert_eq!(row.content.as_deref(), Some("c1"));
    assert_eq!(row.tags, Some(vec![T1.to_string(), T2.to_string()]));
}

#[tokio::test]
async fn an_update_of_content_or_tags_writes_an_index_row_with_what_is_stored_then() {
    let world = World::fresh("memory_db_go_update").await;
    let id = world.created(&s1(), c1()).await;

    // Tags only: the content is the one stored at version 2, unchanged.
    let v2 = world
        .update(&s1(), &id, 1, tags(&[T2]), &["tags"])
        .await
        .expect("update tags")
        .meta
        .expect("meta");
    // Content only: the tags are the ones stored at version 3.
    let v3 = world
        .update(&s1(), &id, 2, content("c3"), &["content"])
        .await
        .expect("update content")
        .meta
        .expect("meta");

    let rows = outbox(&world).await;
    assert_eq!(rows.len(), 3, "{rows:?}");
    let (r2, r3) = (&rows[1], &rows[2]);
    assert_eq!((r2.version, r2.kind), (2, INDEX));
    assert_eq!(r2.meta, v2);
    assert_eq!(r2.content.as_deref(), Some("c1"));
    assert_eq!(r2.tags, Some(vec![T2.to_string()]));
    assert_eq!((r3.version, r3.kind), (3, INDEX));
    assert_eq!(r3.meta, v3);
    assert_eq!(r3.content.as_deref(), Some("c3"));
    assert_eq!(r3.tags, Some(vec![T2.to_string()]));
}

#[tokio::test]
async fn an_update_of_neither_content_nor_tags_bumps_the_version_and_writes_no_row() {
    let world = World::fresh("memory_db_go_update_anchor").await;
    let id = world.created(&s1(), c1()).await;
    let anchored = Memory {
        is_anchor: true,
        ..Default::default()
    };
    let meta = world
        .update(&s1(), &id, 1, anchored, &["is_anchor"])
        .await
        .expect("update is_anchor")
        .meta
        .expect("meta");
    assert_eq!(meta.version, 2);
    assert_eq!(outbox_count(&world).await, 1, "the create's row alone");
}

#[tokio::test]
async fn adjust_heat_and_set_embedding_write_no_row() {
    let world = World::fresh("memory_db_go_heat_embedding").await;
    let id = world.created(&s1(), c1()).await;
    world
        .db
        .adjust_heat(Request::new(AdjustHeatRequest {
            idempotency: Some(Idempotency { key: fresh_key() }),
            scope: Some(s1()),
            id: id.clone(),
            decay: 0.5,
            delta: 1.0,
        }))
        .await
        .expect("adjust heat");
    let mut v = vec![0.0; VECTOR_WIDTH];
    v[0] = 1.0;
    let written = world
        .db
        .set_embedding_as(
            Some(MEMORY_CALLER),
            Request::new(SetEmbeddingRequest {
                scope: telemetry(),
                id,
                for_version: 1,
                checkpoint_sha256: CHECKPOINT.into(),
                model: "m".into(),
                embedding: v,
            }),
        )
        .await
        .expect("set embedding")
        .into_inner()
        .written;
    assert!(written);
    assert_eq!(outbox_count(&world).await, 1, "the create's row alone");
}

#[tokio::test]
async fn delete_writes_one_forget_row_at_the_version_it_wrote() {
    let world = World::fresh("memory_db_go_delete").await;
    let id = world.created(&s1(), c1()).await;
    world
        .update(&s1(), &id, 1, content("c2"), &["content"])
        .await
        .expect("update");
    let answer = world.delete(&s1(), &id, 2).await.expect("delete");
    assert_eq!(answer, DeleteMemoryResponse {}, "the response stays empty");

    let rows = outbox(&world).await;
    assert_eq!(rows.len(), 3, "{rows:?}");
    let forget = &rows[2];
    assert_eq!((forget.version, forget.kind), (3, FORGET));
    assert_eq!(forget.content, None);
    assert_eq!(forget.tags, None);

    // The row as stored at version 3, `deleted_at` included.
    let (version, deleted_us, updated_us): (i64, i64, i64) = sqlx::query_as(
        "SELECT version, (EXTRACT(EPOCH FROM deleted_at) * 1000000)::BIGINT,
                (EXTRACT(EPOCH FROM updated_at) * 1000000)::BIGINT
         FROM memory WHERE id = $1",
    )
    .bind(&id)
    .fetch_one(&world.pool)
    .await
    .expect("row");
    assert_eq!(version, 3);
    let meta = &forget.meta;
    assert_eq!(meta.id, id);
    assert_eq!(meta.version, 3);
    assert_eq!(meta.owner_user_id, U1);
    assert_eq!(meta.project_id, P_A);
    let micros = |t: &prost_types::Timestamp| t.seconds * 1_000_000 + i64::from(t.nanos) / 1_000;
    assert_eq!(meta.deleted_at.as_ref().map(micros), Some(deleted_us));
    assert_eq!(meta.updated_at.as_ref().map(micros), Some(updated_us));
}

#[tokio::test]
async fn a_replay_of_each_write_answers_from_the_claim_and_writes_no_second_row() {
    let world = World::fresh("memory_db_go_replay").await;
    let (kc, ku, kd) = (fresh_key(), fresh_key(), fresh_key());
    let first = world.create_keyed(&s1(), c1(), &kc).await.expect("create");
    let again = world.create_keyed(&s1(), c1(), &kc).await.expect("replay");
    assert_eq!(first, again);
    let id = first.meta.expect("meta").id;

    let u1 = world
        .update_keyed(&s1(), &id, 1, content("c2"), &["content"], &ku)
        .await
        .expect("update");
    let u2 = world
        .update_keyed(&s1(), &id, 1, content("c2"), &["content"], &ku)
        .await
        .expect("replay");
    assert_eq!(u1, u2);

    world
        .delete_keyed(&s1(), &id, 2, &kd)
        .await
        .expect("delete");
    world
        .delete_keyed(&s1(), &id, 2, &kd)
        .await
        .expect("replay");

    let versions: Vec<i64> = outbox(&world).await.iter().map(|r| r.version).collect();
    assert_eq!(versions, [1, 2, 3], "one row per write, none per replay");
}

#[tokio::test]
async fn a_refused_write_writes_no_row() {
    let world = World::fresh("memory_db_go_refused").await;
    let id = world.created(&s1(), c1()).await;
    let update = world
        .update(&s1(), &id, 7, content("c2"), &["content"])
        .await
        .unwrap_err();
    assert_eq!(update.code(), Code::FailedPrecondition);
    let delete = world.delete(&s1(), &id, 7).await.unwrap_err();
    assert_eq!(delete.code(), Code::FailedPrecondition);
    assert_eq!(outbox_count(&world).await, 1, "the create's row alone");
}

/// A deferred constraint trigger on the outbox raises at COMMIT, so the
/// fault lands after the outbox insert and before the commit completes.
async fn fail_at_commit(world: &World) {
    sqlx::raw_sql(
        "CREATE FUNCTION fail_at_commit() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'injected before commit'; END $$;
         CREATE CONSTRAINT TRIGGER fail_at_commit AFTER INSERT ON memory_graph_outbox
           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION fail_at_commit();",
    )
    .execute(&world.pool)
    .await
    .expect("trigger");
}

#[tokio::test]
async fn a_fault_after_the_outbox_insert_rolls_the_whole_write_back() {
    let world = World::fresh("memory_db_go_fault").await;
    let id = world.created(&s1(), c1()).await;
    let (before, claims_before) = (world.row_text(&id).await, claims(&world).await);
    fail_at_commit(&world).await;

    assert!(world.create(&s1(), c1()).await.is_err(), "create");
    assert!(
        world
            .update(&s1(), &id, 1, content("c2"), &["content"])
            .await
            .is_err(),
        "update"
    );
    assert!(world.delete(&s1(), &id, 1).await.is_err(), "delete");

    assert_eq!(
        outbox_count(&world).await,
        1,
        "the first create's row alone"
    );
    assert_eq!(world.rows().await, 1, "no second memory");
    assert_eq!(world.row_text(&id).await, before, "the memory is unchanged");
    assert_eq!(claims(&world).await, claims_before, "no claim remains");
}

#[tokio::test]
async fn a_deadlock_on_the_outbox_insert_retries_the_write_and_leaves_one_row() {
    let world = World::fresh("memory_db_go_deadlock").await;
    sqlx::raw_sql(
        "CREATE SEQUENCE attempts;
         CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF nextval('attempts') <= 2 THEN
             RAISE EXCEPTION 'injected' USING ERRCODE = '40P01';
           END IF;
           RETURN NEW;
         END $$;
         CREATE TRIGGER boom BEFORE INSERT ON memory_graph_outbox
           FOR EACH ROW EXECUTE FUNCTION boom();",
    )
    .execute(&world.pool)
    .await
    .expect("trigger");
    world.created(&s1(), c1()).await;
    assert_eq!(world.rows().await, 1);
    assert_eq!(outbox_count(&world).await, 1);
    assert_eq!(claims(&world).await, 1);
}

// ── ListGraphOutbox ─────────────────────────────────────────────────────────

#[tokio::test]
async fn pages_of_500_over_1201_rows_hold_500_500_and_201_in_key_order() {
    let world = World::fresh("memory_db_go_pages").await;
    let keys = bulk(&world, 1_201).await;
    let (rows, sizes) = all_pages(&world, 500).await;
    assert_eq!(sizes, [500, 500, 201]);
    let got: Vec<(String, i64)> = rows
        .iter()
        .map(|r| (r.memory_id.clone(), r.version as i64))
        .collect();
    assert_eq!(got, keys, "ascending (memory_id, version), each row once");
    let unique: HashSet<_> = got.iter().collect();
    assert_eq!(unique.len(), 1_201);
    // Two rows of one memory, in version order, and the snapshot travels.
    assert_eq!(rows[0].memory_id, rows[1].memory_id);
    assert_eq!((rows[0].version, rows[1].version), (1, 2));
    assert_eq!(rows[0].kind, GraphOutboxKind::Index as i32);
    assert_eq!(rows[0].content, "bulk");
    assert!(rows[0].meta.is_some() && rows[0].created_at.is_some());
}

/// The most bytes one `ListGraphOutboxResponse` encodes to (erratum, #1446).
const BUDGET: usize = 4_194_304;

#[tokio::test]
async fn a_page_is_cut_by_bytes_before_rows() {
    let world = World::fresh("memory_db_go_bytes").await;
    // Three rows of 1.5 MiB pass 4 MiB; two fit.
    let keys = sized(&world, &[1_572_864; 5]).await;
    let pages = pages(&world, 500).await;
    let sizes: Vec<usize> = pages.iter().map(|p| p.rows.len()).collect();
    assert_eq!(sizes, [2, 2, 1], "cut by bytes, before 500 rows");
    let rows: Vec<GraphOutboxRow> = pages.iter().flat_map(|p| p.rows.clone()).collect();
    assert_eq!(keys_of(&rows), keys, "every row once, in key order");
    let mut start = 0;
    for page in &pages {
        assert!(page.encoded_len() <= BUDGET, "{}", page.encoded_len());
        let end = start + page.rows.len();
        if end < rows.len() {
            // One row more, with the token that page would carry, passes.
            let longer = ListGraphOutboxResponse {
                rows: rows[start..=end].to_vec(),
                next_page_token: if end + 1 < rows.len() {
                    format!("{}/{}", rows[end].memory_id, rows[end].version)
                } else {
                    String::new()
                },
            };
            assert!(longer.encoded_len() > BUDGET, "the longest prefix");
        }
        start = end;
    }
}

#[tokio::test]
async fn a_row_over_the_budget_comes_back_alone_and_the_drain_moves_on() {
    let world = World::fresh("memory_db_go_oversized").await;
    // Content at the 4,194,304-byte payload bound, plus Meta, tags and
    // framing, between two small rows.
    let keys = sized(&world, &[10, BUDGET as i32, 10]).await;
    let pages = pages(&world, 500).await;
    let sizes: Vec<usize> = pages.iter().map(|p| p.rows.len()).collect();
    assert_eq!(sizes, [1, 1, 1]);
    assert!(pages[1].encoded_len() > BUDGET);
    assert_eq!(pages[1].rows[0].content.len(), BUDGET, "returned whole");
    assert!(!pages[1].next_page_token.is_empty(), "more rows follow");
    let rows: Vec<GraphOutboxRow> = pages.into_iter().flat_map(|p| p.rows).collect();
    assert_eq!(keys_of(&rows), keys, "every row once, in key order");

    // The oversized row first, and the oversized row last.
    let world = World::fresh("memory_db_go_oversized_ends").await;
    let first = sized(&world, &[BUDGET as i32, 10]).await;
    let answer = list(&world, 500, "").await.expect("first page");
    assert_eq!(keys_of(&answer.rows), first[..1]);
    assert!(!answer.next_page_token.is_empty(), "more rows follow");
    let world = World::fresh("memory_db_go_oversized_alone").await;
    let alone = sized(&world, &[BUDGET as i32]).await;
    let answer = list(&world, 500, "").await.expect("only page");
    assert_eq!(keys_of(&answer.rows), alone);
    assert!(answer.next_page_token.is_empty(), "no row follows");
}

#[tokio::test]
async fn page_size_bounds_and_an_unreadable_token() {
    let world = World::fresh("memory_db_go_bounds").await;
    let keys = bulk(&world, 1_201).await;
    assert_eq!(list(&world, 0, "").await.expect("0").rows.len(), 500);
    assert_eq!(
        list(&world, 5_000, "").await.expect("5000").rows.len(),
        1_000
    );
    assert_eq!(
        list(&world, -1, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let good = list(&world, 1, "").await.expect("1").next_page_token;
    assert!(!good.is_empty());
    let (id, _) = &keys[0];
    for bad in [
        "x".to_string(),
        id.clone(),
        format!("{id}/0"),
        format!("{id}/-1"),
        format!("{id}/x"),
        format!("{id}/9223372036854775808"),
        format!("{}/1", id.to_ascii_uppercase()),
        "yadgar:task:0192f3c1-8a4e-7c2d-9b11-00000000000a/1".to_string(),
        format!("{good} "),
    ] {
        assert_eq!(
            list(&world, 0, &bad).await.unwrap_err().code(),
            Code::InvalidArgument,
            "{bad}"
        );
    }
}

#[tokio::test]
async fn a_scope_naming_no_user_lists_every_owner_and_project() {
    let world = World::fresh("memory_db_go_owners").await;
    let mut ids = HashSet::new();
    for user in [U1, U2] {
        for project in [P_A, P_B, ""] {
            let class = if project.is_empty() {
                ScopeProjectClass::Unspecified
            } else {
                ScopeProjectClass::Org
            };
            ids.insert(world.created(&scope(user, project, class), c1()).await);
        }
    }
    let (rows, _) = all_pages(&world, 0).await;
    let listed: HashSet<String> = rows.into_iter().map(|r| r.memory_id).collect();
    assert_eq!(listed, ids);
}

#[tokio::test]
async fn a_pass_over_the_pages_writes_nothing() {
    let world = World::fresh("memory_db_go_read_only").await;
    for _ in 0..5 {
        world.created(&s1(), c1()).await;
    }
    bulk(&world, 30).await;
    let before = snapshot(&world).await;
    let (rows, _) = all_pages(&world, 7).await;
    assert_eq!(rows.len(), 35);
    assert_eq!(snapshot(&world).await, before);
}

#[tokio::test]
async fn an_empty_outbox_answers_one_empty_page() {
    let world = World::fresh("memory_db_go_empty").await;
    let answer = list(&world, 0, "").await.expect("empty");
    assert!(answer.rows.is_empty());
    assert!(answer.next_page_token.is_empty());
}

#[tokio::test]
async fn the_page_query_reads_the_key_range_and_sorts_nothing() {
    let world = World::fresh("memory_db_go_explain").await;
    let keys = bulk(&world, 10_000).await;
    sqlx::query("ANALYZE memory_graph_outbox")
        .execute(&world.pool)
        .await
        .expect("analyze");
    let (mid, mid_version) = &keys[4_999];
    for token in [None, Some((mid.as_str(), *mid_version as u64))] {
        let plan = yadgar_memory_db::graph_outbox::explain(&world.pool, token, 500)
            .await
            .expect("explain");
        assert!(!plan.contains("Sort"), "{token:?}: {plan}");
        assert!(!plan.contains("Seq Scan"), "{token:?}: {plan}");
        assert!(
            plan.contains("Index Scan using memory_graph_outbox_pkey"),
            "{token:?}: {plan}"
        );
        if token.is_some() {
            assert!(
                plan.contains("Index Cond: (ROW((memory_id)::text, version) > ROW("),
                "{plan}"
            );
        }
    }
}

/// The rows the top node of an `EXPLAIN ANALYZE` plan returned: for the
/// content read, the rows whose content the engine hands to memory-db.
fn returned(plan: &str) -> usize {
    let top = plan.lines().next().expect("a plan");
    let (_, after) = top.split_once("actual rows=").expect("an ANALYZE plan");
    after
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .and_then(|n| n.parse().ok())
        .expect("a row count")
}

#[tokio::test]
async fn the_page_query_outputs_the_content_length_and_not_the_content() {
    let world = World::fresh("memory_db_go_lengths").await;
    let keys = bulk(&world, 4).await;
    let (id, version) = &keys[1];
    for token in [None, Some((id.as_str(), *version as u64))] {
        let plan = yadgar_memory_db::graph_outbox::explain_columns(&world.pool, token, 500)
            .await
            .expect("explain");
        let outputs: Vec<&str> = plan
            .lines()
            .filter(|l| l.trim_start().starts_with("Output:"))
            .collect();
        assert!(!outputs.is_empty(), "{token:?}: {plan}");
        for line in outputs {
            // Every `content` this read outputs is inside `octet_length(`.
            assert!(line.contains("octet_length("), "{token:?}: {line}");
            assert_eq!(
                line.matches("content").count(),
                line.matches("octet_length(").count(),
                "{token:?}: the first read outputs content: {line}"
            );
        }
    }
}

#[tokio::test]
async fn the_content_read_returns_the_page_and_no_row_after_it() {
    let world = World::fresh("memory_db_go_content_read").await;
    // 3 MB, then two rows of 2.5 MB, then 10 bytes: pages of 1, 1 and 2.
    let keys = sized(&world, &[3_000_000, 2_500_000, 2_500_000, 10]).await;
    let sizes: Vec<usize> = pages(&world, 500)
        .await
        .iter()
        .map(|p| p.rows.len())
        .collect();
    assert_eq!(sizes, [1, 1, 2]);
    let explain = |after: Option<usize>| {
        let token = after.map(|n| (keys[n].0.as_str(), keys[n].1 as u64));
        let pool = world.pool.clone();
        async move {
            yadgar_memory_db::graph_outbox::explain_content(&pool, token, 500)
                .await
                .expect("explain the content read")
        }
    };
    for (after, page) in [(None, 1), (Some(0), 1), (Some(1), 2)] {
        let plan = explain(after).await;
        assert_eq!(returned(&plan), page, "{after:?}: {plan}");
    }
}

#[tokio::test]
async fn the_content_read_reads_the_page_key_range_and_sorts_nothing() {
    let world = World::fresh("memory_db_go_content_explain").await;
    let keys = bulk(&world, 10_000).await;
    sqlx::query("ANALYZE memory_graph_outbox")
        .execute(&world.pool)
        .await
        .expect("analyze");
    let (mid, mid_version) = &keys[4_999];
    for token in [None, Some((mid.as_str(), *mid_version as u64))] {
        let plan = yadgar_memory_db::graph_outbox::explain_content(&world.pool, token, 500)
            .await
            .expect("explain");
        assert!(!plan.contains("Sort"), "{token:?}: {plan}");
        assert!(!plan.contains("Seq Scan"), "{token:?}: {plan}");
        assert!(
            plan.contains("Index Scan using memory_graph_outbox_pkey"),
            "{token:?}: {plan}"
        );
        if token.is_some() {
            assert!(
                plan.contains("Index Cond: (ROW((memory_id)::text, version) > ROW("),
                "{plan}"
            );
        }
        // 500 rows, not the 501st the first read looks ahead to.
        assert_eq!(returned(&plan), 500, "{token:?}: {plan}");
    }
}

// ── AckGraphOutbox ──────────────────────────────────────────────────────────

#[tokio::test]
async fn an_ack_deletes_the_named_row_and_no_other() {
    let world = World::fresh("memory_db_go_ack").await;
    let keys = bulk(&world, 4).await;
    let (id, version) = &keys[1];
    ack(&world, vec![key(id, *version as u64)])
        .await
        .expect("ack");
    let left: Vec<(String, i64)> = outbox(&world)
        .await
        .into_iter()
        .map(|r| (r.memory_id, r.version))
        .collect();
    assert_eq!(left, [keys[0].clone(), keys[2].clone(), keys[3].clone()]);
}

#[tokio::test]
async fn an_ack_of_a_key_with_no_row_and_of_no_keys_is_ok() {
    let world = World::fresh("memory_db_go_ack_absent").await;
    let keys = bulk(&world, 2).await;
    let (id, _) = &keys[0];
    ack(
        &world,
        vec![key(id, 7), key("yadgar:memory:none", 1), key(id, u64::MAX)],
    )
    .await
    .expect("absent keys are OK");
    ack(&world, vec![]).await.expect("no keys is OK");
    // The same key twice, and a second ack of an acked key, converge.
    ack(&world, vec![key(id, 1), key(id, 1)])
        .await
        .expect("twice");
    ack(&world, vec![key(id, 1)]).await.expect("again");
    assert_eq!(outbox_count(&world).await, 1);
}

#[tokio::test]
async fn an_ack_of_1001_keys_or_of_version_0_is_refused_and_deletes_nothing() {
    let world = World::fresh("memory_db_go_ack_refused").await;
    let keys = bulk(&world, 1_001).await;
    let all: Vec<OutboxKey> = keys.iter().map(|(m, v)| key(m, *v as u64)).collect();
    let status = ack(&world, all.clone()).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert_eq!(outbox_count(&world).await, 1_001);

    let mut with_zero = all[..999].to_vec();
    with_zero.push(key(&keys[0].0, 0));
    let status = ack(&world, with_zero).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert_eq!(outbox_count(&world).await, 1_001);

    // A NUL cannot name a row PostgreSQL stores: refused, not INTERNAL.
    let status = ack(&world, vec![all[0].clone(), key("a\0b", 1)])
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert_eq!(outbox_count(&world).await, 1_001);

    // 1,000 keys is the bound, inclusive.
    ack(&world, all[..1_000].to_vec()).await.expect("1,000");
    assert_eq!(outbox_count(&world).await, 1);
}

// ── the caller gate ─────────────────────────────────────────────────────────

const OTHERS: [Option<&str>; 6] = [
    None,
    Some("memory"),
    Some("heat-caller"),
    Some("gateway-caller"),
    Some("MEMORY-CALLER"),
    Some("memory-caller "),
];

#[tokio::test]
async fn any_other_caller_or_none_is_refused_on_both_verbs_before_a_row_is_read() {
    // The whole pool, held for the test: a call that reached the pool would
    // answer the acquire ceiling, never PERMISSION_DENIED.
    let world =
        World::exhaustible("memory_db_go_gate", std::time::Duration::from_millis(200)).await;
    let _held = world.pool.acquire().await.expect("hold the pool");
    let _held2 = world.pool.acquire().await.expect("hold the pool");
    for caller in OTHERS {
        let status = list_as(&world, caller, 0, "").await.unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied, "list {caller:?}");
        let status = ack_as(&world, caller, vec![key("yadgar:memory:x", 1)])
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied, "ack {caller:?}");
    }
    // The gate is first: a bad page size or key is still PERMISSION_DENIED.
    let status = list_as(&world, Some("heat-caller"), -1, "garbage")
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::PermissionDenied);
    let status = ack_as(&world, Some("heat-caller"), vec![key("x", 0)])
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::PermissionDenied);
}

#[tokio::test]
async fn a_refused_ack_deletes_nothing() {
    let world = World::fresh("memory_db_go_gate_rows").await;
    let keys = bulk(&world, 3).await;
    let all: Vec<OutboxKey> = keys.iter().map(|(m, v)| key(m, *v as u64)).collect();
    for caller in OTHERS {
        assert_eq!(
            ack_as(&world, caller, all.clone())
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    assert_eq!(outbox_count(&world).await, 3);
}

#[tokio::test]
async fn the_trait_methods_refuse_a_request_with_no_certificate() {
    let world = World::fresh("memory_db_go_no_cert").await;
    world.created(&s1(), c1()).await;
    let status = world
        .db
        .list_graph_outbox(Request::new(list_request(0, "")))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    let id = outbox(&world).await[0].memory_id.clone();
    let status = world
        .db
        .ack_graph_outbox(Request::new(ack_request(vec![key(&id, 1)])))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
    assert_eq!(outbox_count(&world).await, 1);
}

// ── lock order ──────────────────────────────────────────────────────────────

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// A second service onto the same database, as another replica's would be.
async fn replica(db: &str) -> yadgar_memory_db::service::MemoryDb {
    let options: PgConnectOptions = format!("{}/{db}", support::base_dsn())
        .parse::<PgConnectOptions>()
        .expect("dsn")
        .disable_statement_logging();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .expect("pool");
    yadgar_memory_db::service::MemoryDb::new(pool, yadgar_memory_db::project_arm::ProjectArm::On)
}

/// Every replica drains the same rows, so overlapping acks are the normal
/// case. Two replicas ack the same 1,000 keys at once, one list reversed:
/// both answer OK, every row goes, and nothing meets a deadlock (a deadlock
/// would log a WARN from `sql::retry::engine` before it is retried).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_replicas_acking_the_same_keys_both_answer_ok_and_meet_no_deadlock() {
    let log = Captured::default();
    tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_max_level(tracing::Level::WARN)
        .try_init()
        .expect("one subscriber in this binary");

    let db = "memory_db_go_ack_race";
    let world = World::fresh(db).await;
    let (a, b) = (Arc::new(replica(db).await), Arc::new(replica(db).await));
    for round in 0..5 {
        let keys = bulk(&world, 1_000).await;
        let forward: Vec<OutboxKey> = keys.iter().map(|(m, v)| key(m, *v as u64)).collect();
        let mut backward = forward.clone();
        backward.reverse();
        let barrier = Arc::new(Barrier::new(2));
        let mut tasks = Vec::new();
        for (svc, keys) in [(a.clone(), forward), (b.clone(), backward)] {
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                svc.ack_graph_outbox_as(Some(MEMORY_CALLER), Request::new(ack_request(keys)))
                    .await
                    .map(|_| ())
            }));
        }
        for task in tasks {
            task.await.expect("task").expect("ack answers OK");
        }
        assert_eq!(outbox_count(&world).await, 0, "round {round}");
    }
    // memory-db's statement path only (`sql::retry::engine` warns on every
    // deadlock or lock timeout before it retries): the subscriber is the
    // binary's, so other tests' gate refusals and sqlx's slow-statement
    // warnings land in it too.
    let text = String::from_utf8(log.0.lock().expect("log").clone()).expect("utf8");
    for line in text.lines().filter(|l| l.contains("yadgar_memory_db::sql")) {
        assert!(
            !line.contains("WARN") && !line.contains("ERROR"),
            "a replica logged: {line}"
        );
    }
}

/// Writes, both M21 sweeps and acks at once: the outbox insert takes no lock
/// the sweeps take (no foreign key, a new key), so every call answers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_sweeps_and_acks_at_once_all_answer() {
    use yadgar_memory_db::sweep::{self, ClaimBatch, TombstoneBatch};
    use yadgar_sweep::pg::run_pass;
    use yadgar_sweep::Outcome;

    let db = "memory_db_go_mixed";
    let world = World::fresh(db).await;
    let other = replica(db).await;
    let mut ids = Vec::new();
    for _ in 0..40 {
        ids.push(world.created(&s1(), c1()).await);
    }
    // Old tombstones and old AdjustHeat claims for the sweeps to take.
    sqlx::query(
        "INSERT INTO memory (id, version, project_id, owner_user_id, visibility, created_by,
                             updated_by, created_at, updated_at, deleted_at, content)
         SELECT 'yadgar:memory:t-' || g, 1, 'p', 'u', 1, 'u', 'u', now(), now(),
                now() - interval '45 days', 'x' FROM generate_series(1, 500) g",
    )
    .execute(&world.pool)
    .await
    .expect("tombstones");
    sqlx::query(
        "INSERT INTO memory_write (project_id, user_id, idem_key, rpc, response, created_at)
         SELECT 'p', 'u', 'h' || g, 'AdjustHeat', ''::bytea, now() - interval '45 days'
         FROM generate_series(1, 500) g",
    )
    .execute(&world.pool)
    .await
    .expect("claims");

    let pool = world.pool.clone();
    let sweeps = tokio::spawn(async move {
        let (claims, tombs) = (
            sweep::claim_spec(30).expect("spec"),
            sweep::tombstone_spec(30).expect("spec"),
        );
        let c = run_pass(&pool, &claims, &ClaimBatch);
        let t = run_pass(&pool, &tombs, &TombstoneBatch);
        tokio::join!(c, t)
    });
    let writes = async {
        for id in &ids[..20] {
            world
                .update(&s1(), id, 1, content("c2"), &["content"])
                .await
                .expect("update");
        }
        for id in &ids[20..] {
            world.delete(&s1(), id, 1).await.expect("delete");
        }
    };
    let acks = async {
        for id in &ids {
            other
                .ack_graph_outbox_as(
                    Some(MEMORY_CALLER),
                    Request::new(ack_request(vec![key(id, 1), key(id, 2)])),
                )
                .await
                .expect("ack");
        }
    };
    tokio::join!(writes, acks);
    let (c, t) = sweeps.await.expect("sweeps");
    assert_eq!(c.outcome, Outcome::Ok, "{c:?}");
    assert_eq!(t.outcome, Outcome::Ok, "{t:?}");
    // Every write's row exists or was acked; nothing else is in the table.
    let rows = outbox(&world).await;
    assert!(rows.iter().all(|r| ids.contains(&r.memory_id)), "{rows:?}");
}

#[tokio::test]
async fn graph_outbox_kind_values_match_the_column() {
    assert_eq!(GraphOutboxKind::Index as i16, INDEX);
    assert_eq!(GraphOutboxKind::Forget as i16, FORGET);
}
