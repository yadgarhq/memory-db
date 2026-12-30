//! `SearchMemoriesResponse.stale_vectors` (plan M31, yaadgaar #1440,
//! ADR-1896).
//!
//! `C1` and `C2` are two checkpoints. Every query vector here is sent under
//! `C2`, so a row embedded under `C1` is stale and a row with no vector (a
//! null checkpoint) is not. The flag reads the READ SET (live, unexpired, in
//! reach, not in `exclude_ids`, matching `require_tags`), never the hits.
//!
//! Every test runs against a real PostgreSQL 17 with pgvector and
//! pg_textsearch, as `tests/search_vector.rs` does.

mod support;

use support::memory::*;
use support::World;
use tonic::Request;
use yadgar_memory_db::caller::MEMORY_CALLER;
use yadgar_memory_db::embedding::VECTOR_WIDTH;
use yadgar_memory_db::pb::yadgar::common::v1::{Scope, ScopeProjectClass, Visibility};
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;
use yadgar_memory_db::pb::yadgar::recall::v1::ScoreKind;
use yadgar_memory_db::pb::yadgar::tag::v1::TagIdSet;
use yadgar_memory_db::project_arm::ProjectArm;
use yadgar_memory_db::search;

const C1: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const C2: &str = "2222222222222222222222222222222222222222222222222222222222222222";

/// A unit vector between axis 0 and axis 1.
fn at(angle: f32) -> Vec<f32> {
    let mut v = vec![0.0; VECTOR_WIDTH];
    v[0] = angle.cos();
    v[1] = angle.sin();
    v
}

fn memory(content: &str, tags: &[&str], visibility: Visibility) -> Memory {
    with_visibility(
        Memory {
            content: content.into(),
            tags: tags.iter().map(|t| (*t).to_string()).collect(),
            ..Default::default()
        },
        visibility,
        "",
    )
}

fn private(content: &str) -> Memory {
    memory(content, &[], Visibility::Private)
}

/// A search for `query` under checkpoint `C2`, with `vector` (empty for none).
fn request(scope: &Scope, query: &str, limit: i32, vector: Vec<f32>) -> SearchMemoriesRequest {
    SearchMemoriesRequest {
        scope: Some(scope.clone()),
        query_text: query.into(),
        limit,
        query_embedding_checkpoint_sha256: if vector.is_empty() { "" } else { C2 }.into(),
        query_embedding: vector,
        ..Default::default()
    }
}

trait Stale {
    async fn answer(&self, req: SearchMemoriesRequest) -> SearchMemoriesResponse;
    async fn stale(&self, req: SearchMemoriesRequest) -> bool;
    async fn embed(&self, id: &str, checkpoint: &str, v: Vec<f32>);
    async fn embedded(&self, scope: &Scope, m: Memory, checkpoint: &str, v: Vec<f32>) -> String;
    async fn writes(&self) -> i64;
}

impl Stale for World {
    async fn answer(&self, req: SearchMemoriesRequest) -> SearchMemoriesResponse {
        self.db
            .search_memories(Request::new(req))
            .await
            .expect("search")
            .into_inner()
    }

    async fn stale(&self, req: SearchMemoriesRequest) -> bool {
        self.answer(req).await.stale_vectors
    }

    async fn embed(&self, id: &str, checkpoint: &str, v: Vec<f32>) {
        let written = self
            .db
            .set_embedding_as(
                Some(MEMORY_CALLER),
                Request::new(SetEmbeddingRequest {
                    scope: None,
                    id: id.into(),
                    for_version: 1,
                    checkpoint_sha256: checkpoint.into(),
                    model: "all-MiniLM-L6-v2".into(),
                    embedding: v,
                }),
            )
            .await
            .expect("SetEmbedding")
            .into_inner()
            .written;
        assert!(written, "{id} is at version 1");
    }

    async fn embedded(&self, scope: &Scope, m: Memory, checkpoint: &str, v: Vec<f32>) -> String {
        let id = self.created(scope, m).await;
        self.embed(&id, checkpoint, v).await;
        id
    }

    async fn writes(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM memory_write")
            .fetch_one(&self.pool)
            .await
            .expect("count memory_write")
    }
}

fn hits(answer: &SearchMemoriesResponse) -> Vec<(String, ScoreKind, u64)> {
    answer
        .hits
        .iter()
        .map(|h| {
            let kind = ScoreKind::try_from(h.score_kind).expect("a known kind");
            (h.id.clone(), kind, h.score.to_bits())
        })
        .collect()
}

/// § M31 criterion 1: one live row under `C1` sets the flag. With every
/// embedded row under `C2`, and rows with no vector, it is false: a null
/// checkpoint is not stale.
#[tokio::test]
async fn a_row_under_another_checkpoint_is_stale_and_a_null_one_is_not() {
    let w = World::fresh("memory_db_stale_basic").await;
    let s = s1();
    w.embedded(&s, private("current words"), C2, at(0.1)).await;
    w.created(&s, private("no vector words")).await;
    w.created(&s, private("another unembedded row")).await;
    assert!(
        !w.stale(request(&s, "words", 20, at(0.0))).await,
        "C2 rows and null-checkpoint rows only: nothing is stale"
    );

    w.embedded(&s, private("old words"), C1, at(0.2)).await;
    assert!(w.stale(request(&s, "words", 20, at(0.0))).await);
}

/// § M31 criterion 2: an empty `query_embedding` never sets the flag, even
/// with `query_embedding_checkpoint_sha256` set and a live row under `C1`.
#[tokio::test]
async fn without_a_query_vector_the_flag_is_false() {
    let w = World::fresh("memory_db_stale_no_vector").await;
    let s = s1();
    w.embedded(&s, private("old words"), C1, at(0.0)).await;

    assert!(!w.stale(request(&s, "words", 20, vec![])).await);
    let mut req = request(&s, "words", 20, vec![]);
    req.query_embedding_checkpoint_sha256 = C2.into();
    assert!(
        !w.stale(req).await,
        "a checkpoint alone is not a query vector"
    );
    // The control: the same row is stale once a vector is sent.
    assert!(w.stale(request(&s, "words", 20, at(0.0))).await);
}

/// § M31 criterion 3: the flag reads the read set, not the hits. A stale row
/// ranked below `limit 1` counts; so does one whose content does not match
/// `query_text`.
#[tokio::test]
async fn a_stale_row_outside_the_hits_counts() {
    let w = World::fresh("memory_db_stale_not_hits").await;
    let s = s1();
    let top = w
        .embedded(&s, private("zebra zebra zebra"), C2, at(0.0))
        .await;
    let below = w.embedded(&s, private("zebra"), C1, at(0.0)).await;

    let answer = w.answer(request(&s, "zebra", 1, at(0.0))).await;
    assert_eq!(answer.hits.len(), 1);
    assert_eq!(answer.hits[0].id, top);
    assert_ne!(answer.hits[0].id, below);
    assert!(
        answer.stale_vectors,
        "a stale row ranked below limit counts"
    );

    let w = World::fresh("memory_db_stale_no_match").await;
    w.embedded(&s, private("zebra"), C2, at(0.0)).await;
    w.embedded(&s, private("quokka"), C1, at(0.0)).await;
    let answer = w.answer(request(&s, "zebra", 20, at(0.0))).await;
    assert!(
        answer
            .hits
            .iter()
            .all(|h| h.score_kind != ScoreKind::Bm25 as i32 || !h.snippet.contains("quokka")),
        "the stale row is no BM25 hit"
    );
    assert!(
        answer.stale_vectors,
        "a stale row that misses query_text counts"
    );
}

/// § M31 criterion 4: a stale row outside the read set never counts. Each
/// world holds a fresh `C2` row and exactly one stale row in one excluded
/// state.
#[tokio::test]
async fn a_stale_row_outside_the_read_set_does_not_count() {
    let s = s1();
    let cases: [(&str, &str); 3] = [
        ("memory_db_stale_deleted", "deleted_at = now()"),
        (
            "memory_db_stale_expired",
            "valid_until = now() - INTERVAL '1 second'",
        ),
        ("memory_db_stale_control", "heat = heat"),
    ];
    for (name, set) in cases {
        let w = World::fresh(name).await;
        w.embedded(&s, private("current words"), C2, at(0.0)).await;
        let stale = w.embedded(&s, private("old words"), C1, at(0.0)).await;
        w.set(&stale, set).await;
        let expected = name == "memory_db_stale_control";
        assert_eq!(
            w.stale(request(&s, "words", 20, at(0.0))).await,
            expected,
            "{name}"
        );
    }

    // A PRIVATE row of another user.
    let w = World::fresh("memory_db_stale_theirs").await;
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    w.embedded(&u2, private("their words"), C1, at(0.0)).await;
    assert!(!w.stale(request(&s, "words", 20, at(0.0))).await);
    assert!(
        w.stale(request(&u2, "words", 20, at(0.0))).await,
        "the control: its owner reads it"
    );

    // A row of another project of the same user.
    let w = World::fresh("memory_db_stale_other_project").await;
    let in_b = scope(U1, P_B, ScopeProjectClass::Org);
    w.embedded(&in_b, private("other words"), C1, at(0.0)).await;
    assert!(!w.stale(request(&s, "words", 20, at(0.0))).await);

    // Listed in exclude_ids.
    let w = World::fresh("memory_db_stale_excluded").await;
    let stale = w.embedded(&s, private("old words"), C1, at(0.0)).await;
    let mut req = request(&s, "words", 20, at(0.0));
    req.exclude_ids = vec![stale];
    assert!(!w.stale(req).await);
    assert!(
        w.stale(request(&s, "words", 20, at(0.0))).await,
        "the control: not excluded"
    );

    // Missing a tag id set require_tags names.
    let w = World::fresh("memory_db_stale_tags").await;
    w.embedded(
        &s,
        memory("old words", &[T2], Visibility::Private),
        C1,
        at(0.0),
    )
    .await;
    let mut req = request(&s, "words", 20, at(0.0));
    req.require_tags = vec![TagIdSet {
        ids: vec![T1.into()],
    }];
    assert!(!w.stale(req.clone()).await);
    req.require_tags = vec![TagIdSet {
        ids: vec![T1.into(), T2.into()],
    }];
    assert!(w.stale(req).await, "the control: the set names T2");
}

/// § M31 criterion 5: the PROJECT arm. A PROJECT row of another user in the
/// caller's project counts while the arm is on; one in another project of the
/// read set does not, and with the arm off it does not either.
#[tokio::test]
async fn the_flag_follows_the_project_arm() {
    let s = s1();
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    let shared = memory("shared words", &[], Visibility::Project);

    let w = World::fresh("memory_db_stale_project_on").await;
    w.embedded(&u2, shared.clone(), C1, at(0.0)).await;
    assert!(w.stale(request(&s, "words", 20, at(0.0))).await);

    let w = World::with_arm("memory_db_stale_project_off", ProjectArm::Off).await;
    w.embedded(&u2, shared.clone(), C1, at(0.0)).await;
    assert!(!w.stale(request(&s, "words", 20, at(0.0))).await);

    let w = World::fresh("memory_db_stale_project_pinned").await;
    let u2_b = scope(U2, P_B, ScopeProjectClass::Org);
    w.embedded(&u2_b, shared, C1, at(0.0)).await;
    let reader = Scope {
        project_ids: vec![P_A.into(), P_B.into()],
        ..s1()
    };
    assert!(!w.stale(request(&reader, "words", 20, at(0.0))).await);
    let in_b = Scope {
        project_id: P_B.into(),
        project_ids: vec![P_A.into(), P_B.into()],
        ..s1()
    };
    assert!(
        w.stale(request(&in_b, "words", 20, at(0.0))).await,
        "the control: a member of P_B reaches it"
    );
}

/// § M31 criterion 6: the hits, their order, scores and score_kind are the
/// same before and after a row turns stale, and nothing is written: no row,
/// no `memory_write`, no heat. One world, so BM25's corpus statistics and the
/// ids that break ties do not change between the two answers.
#[tokio::test]
async fn the_hits_are_unchanged_and_nothing_is_written() {
    let w = World::fresh("memory_db_stale_hits").await;
    let s = s1();
    let a = w.embedded(&s, private("zebra one"), C2, at(0.0)).await;
    let b = w.embedded(&s, private("unrelated"), C2, at(0.3)).await;
    let c = w.created(&s, private("zebra two")).await;
    let old = w.created(&s, private("quokka zebra")).await;

    let queries = [
        ("zebra", 20, at(0.0)),
        ("zebra", 1, at(0.0)),
        ("quokka", 20, at(0.0)),
        ("zebra", 20, vec![]),
        ("zebra", 20, vec![0.5; 3]),
    ];
    let mut before = Vec::new();
    for (query, limit, vector) in &queries {
        let answer = w.answer(request(&s, query, *limit, vector.clone())).await;
        assert!(!answer.stale_vectors, "{query} {limit} {}", vector.len());
        before.push(hits(&answer));
    }

    w.embed(&old, C1, at(0.0)).await;
    let rows = [&a, &b, &c, &old];
    let mut texts = Vec::new();
    for id in rows {
        texts.push(w.row_text(id).await);
    }
    let writes = w.writes().await;
    let count = w.rows().await;

    // SetEmbedding is an UPDATE, and pg_textsearch's corpus statistics count
    // the row's old version until vacuum, so a BM25-kind score may move with
    // that WRITE. The ids, their order, every kind and every fused score must
    // not; and the search itself moves nothing: a second answer is the first.
    let ranked = |h: Vec<(String, ScoreKind, u64)>| {
        h.into_iter()
            .map(|(id, kind, score)| (id, kind, (kind != ScoreKind::Bm25).then_some(score)))
            .collect::<Vec<_>>()
    };
    for ((query, limit, vector), expected) in queries.iter().zip(before) {
        let req = || request(&s, query, *limit, vector.clone());
        let answer = w.answer(req()).await;
        assert_eq!(answer.stale_vectors, !vector.is_empty(), "{query} {limit}");
        assert_eq!(
            ranked(hits(&answer)),
            ranked(expected),
            "{query} {limit} {}",
            vector.len()
        );
        assert_eq!(
            hits(&w.answer(req()).await),
            hits(&answer),
            "{query} {limit}"
        );
    }
    for (id, before) in rows.iter().zip(texts) {
        assert_eq!(w.row_text(id).await, before, "{id} unchanged");
    }
    assert_eq!(w.writes().await, writes, "no memory_write");
    assert_eq!(w.rows().await, count, "no row");
}

/// A query vector of another width still carries a vector, so the flag reads
/// the read set as the contract states; the hits stay BM25 only.
#[tokio::test]
async fn a_query_vector_of_another_width_still_reports_stale_rows() {
    let w = World::fresh("memory_db_stale_width").await;
    let s = s1();
    w.embedded(&s, private("old words"), C1, at(0.0)).await;
    let answer = w.answer(request(&s, "words", 20, vec![0.5; 3])).await;
    assert!(answer.stale_vectors);
    assert!(answer
        .hits
        .iter()
        .all(|h| h.score_kind == ScoreKind::Bm25 as i32));
}

/// § M31 criterion 7: the probe is one `EXISTS` statement, read in the same
/// snapshot as both arms (REPEATABLE READ, read only). Its EXPLAIN on 10,000
/// rows is printed for the PR.
#[tokio::test]
async fn the_probe_is_one_exists_statement_in_the_search_snapshot() {
    let w = World::fresh("memory_db_stale_explain").await;
    let s = s1();
    assert_eq!(
        search::snapshot_probe(&w.pool).await.expect("probe"),
        ("repeatable read".to_string(), "on".to_string())
    );

    w.embedded(&s, private("seed"), C2, at(0.0)).await;
    sqlx::query(
        "INSERT INTO memory (id, project_id, owner_user_id, team_id, visibility, content, \
         tags, version, heat, created_by, updated_by, created_at, updated_at, embedding, \
         embedding_checkpoint_sha256) \
         SELECT 'yadgar:memory:' || md5(g::text), project_id, owner_user_id, team_id, \
         visibility, 'filler ' || g, tags, version, heat, created_by, updated_by, created_at, \
         updated_at, embedding, \
         CASE WHEN g % 2 = 0 THEN embedding_checkpoint_sha256 END \
         FROM memory, generate_series(1, 10000) g",
    )
    .execute(&w.pool)
    .await
    .expect("fill 10,000 rows");
    sqlx::query("ANALYZE memory")
        .execute(&w.pool)
        .await
        .expect("analyze");

    let plan =
        search::stale_probe_explain(&w.pool, ProjectArm::On, &request(&s, "words", 20, at(0.0)))
            .await
            .expect("explain");
    println!("EXPLAIN (ANALYZE, BUFFERS) of the stale probe on 10,001 rows:\n{plan}");
    assert!(
        plan.contains("InitPlan") || plan.contains("SubPlan") || plan.contains("Limit"),
        "{plan}"
    );
    assert!(!w.stale(request(&s, "words", 20, at(0.0))).await);
}
