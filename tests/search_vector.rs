//! `SearchMemories`' vector arm and the fusion of the two arms (plan M18,
//! ADR-1832, MO7 (a)).
//!
//! Every test runs against a real PostgreSQL with pgvector and pg_textsearch:
//! the fixture creates both extensions, as the chart does (ADR-1821), and
//! migrations 4 and 5 add the `vector(384)` column and its HNSW index.

mod support;

use support::memory::*;
use support::World;
use tonic::{Code, Request, Status};
use yadgar_memory_db::caller::MEMORY_CALLER;
use yadgar_memory_db::embedding::VECTOR_WIDTH;
use yadgar_memory_db::pb::yadgar::common::v1::{Scope, ScopeProjectClass, Visibility};
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;
use yadgar_memory_db::pb::yadgar::recall::v1::ScoreKind;
use yadgar_memory_db::pb::yadgar::tag::v1::TagIdSet;
use yadgar_memory_db::search::{self, RRF_K};

const C1: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const C2: &str = "2222222222222222222222222222222222222222222222222222222222222222";

/// A unit vector between axis 0 and axis 1: `cos(angle)` on 0, `sin` on 1.
/// Its cosine distance from axis 0 grows with `angle`.
fn at(angle: f32) -> Vec<f32> {
    let mut v = vec![0.0; VECTOR_WIDTH];
    v[0] = angle.cos();
    v[1] = angle.sin();
    v
}

fn private(content: &str, tags: &[&str]) -> Memory {
    with_visibility(
        Memory {
            content: content.into(),
            tags: tags.iter().map(|t| (*t).to_string()).collect(),
            ..Default::default()
        },
        Visibility::Private,
        "",
    )
}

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

trait Vectors {
    async fn search(&self, req: SearchMemoriesRequest) -> Result<Vec<MemoryHit>, Status>;
    async fn hits(&self, req: SearchMemoriesRequest) -> Vec<(String, ScoreKind)>;
    async fn embed(&self, id: &str, checkpoint: &str, v: Vec<f32>);
    async fn embedded(&self, scope: &Scope, memory: Memory, v: Vec<f32>) -> String;
}

impl Vectors for World {
    async fn search(&self, req: SearchMemoriesRequest) -> Result<Vec<MemoryHit>, Status> {
        self.db
            .search_memories(Request::new(req))
            .await
            .map(|r| r.into_inner().hits)
    }

    async fn hits(&self, req: SearchMemoriesRequest) -> Vec<(String, ScoreKind)> {
        self.search(req)
            .await
            .expect("search")
            .into_iter()
            .map(|h| {
                let kind = ScoreKind::try_from(h.score_kind).expect("a known kind");
                (h.id, kind)
            })
            .collect()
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

    async fn embedded(&self, scope: &Scope, memory: Memory, v: Vec<f32>) -> String {
        let id = self.created(scope, memory).await;
        self.embed(&id, C2, v).await;
        id
    }
}

fn ids(hits: &[(String, ScoreKind)]) -> Vec<String> {
    hits.iter().map(|(id, _)| id.clone()).collect()
}

/// § M18 criterion 10: the vector arm returns the rows nearest by cosine, in
/// distance order; a row embedded under C1 is not a vector-arm hit; a row with
/// no vector that matches `query_text` is a BM25-arm hit.
#[tokio::test]
async fn the_vector_arm_returns_the_nearest_rows_under_the_checkpoint() {
    let w = World::fresh("memory_db_vector_nearest").await;
    let s = s1();
    let nearest = w.embedded(&s, private("first words", &[]), at(0.1)).await;
    let second = w.embedded(&s, private("second words", &[]), at(0.4)).await;
    let far = w.embedded(&s, private("third words", &[]), at(1.5)).await;
    let old = w.created(&s, private("old model words", &[])).await;
    w.embed(&old, C1, at(0.0)).await;
    let lexical = w.created(&s, private("zebra crossing", &[])).await;

    // A query text no row holds: only the vector arm answers. Limit 2 takes
    // the two nearest.
    let hits = w.hits(request(&s, "quokka", 2, at(0.0))).await;
    assert_eq!(
        hits,
        [
            (nearest.clone(), ScoreKind::Cosine),
            (second.clone(), ScoreKind::Cosine)
        ]
    );

    let hits = w.hits(request(&s, "quokka", 20, at(0.0))).await;
    assert_eq!(ids(&hits), [nearest.clone(), second.clone(), far.clone()]);
    assert!(!ids(&hits).contains(&old), "C1 is never a vector-arm hit");
    // M31: the C1 row the vector arm dropped is reported (stale_vectors).
    let answer =
        w.db.search_memories(Request::new(request(&s, "quokka", 20, at(0.0))))
            .await
            .expect("search")
            .into_inner();
    assert!(answer.stale_vectors, "the dropped C1 row is reported");

    let hits = w.hits(request(&s, "zebra", 20, at(0.0))).await;
    assert!(
        hits.contains(&(lexical.clone(), ScoreKind::Bm25)),
        "{hits:?}"
    );
    assert!(!ids(&hits).contains(&old));
}

/// § M18 criterion 11: the read predicate applies to the vector arm. A
/// PRIVATE row of u2 nearest to the query is not returned to u1, and neither
/// is an expired or a deleted nearest row.
#[tokio::test]
async fn the_vector_arm_reaches_only_what_a_read_reaches() {
    let w = World::fresh("memory_db_vector_reach").await;
    let s = s1();
    let theirs = w
        .embedded(
            &scope(U2, P_A, ScopeProjectClass::Org),
            private("their words", &[]),
            at(0.0),
        )
        .await;
    let expired = w.embedded(&s, private("expired words", &[]), at(0.0)).await;
    let deleted = w.embedded(&s, private("deleted words", &[]), at(0.0)).await;
    let other_project = w
        .embedded(
            &scope(U1, P_B, ScopeProjectClass::Org),
            private("other project words", &[]),
            at(0.0),
        )
        .await;
    w.set(&expired, "valid_until = now() - INTERVAL '1 second'")
        .await;
    w.set(&deleted, "deleted_at = now()").await;
    let mine = w.embedded(&s, private("my words", &[]), at(1.0)).await;

    let hits = w.hits(request(&s, "quokka", 20, at(0.0))).await;
    assert_eq!(hits, [(mine, ScoreKind::Cosine)]);
    for hidden in [theirs, expired, deleted, other_project] {
        assert!(!ids(&hits).contains(&hidden));
    }
}

/// `exclude_ids` and `require_tags` filter the vector arm as they filter the
/// BM25 arm.
#[tokio::test]
async fn exclude_ids_and_require_tags_apply_to_the_vector_arm() {
    let w = World::fresh("memory_db_vector_filters").await;
    let s = s1();
    let excluded = w.embedded(&s, private("one", &[T1]), at(0.0)).await;
    let untagged = w.embedded(&s, private("two", &[]), at(0.1)).await;
    let tagged = w.embedded(&s, private("three", &[T1]), at(0.2)).await;

    let mut req = request(&s, "quokka", 20, at(0.0));
    req.exclude_ids = vec![excluded.clone()];
    req.require_tags = vec![TagIdSet {
        ids: vec![T1.into()],
    }];
    let hits = w.hits(req).await;
    assert_eq!(hits, [(tagged, ScoreKind::Cosine)]);
    assert!(!ids(&hits).contains(&untagged));
}

/// § M18 criterion 12 (MO7 (a)): BM25 only is SCORE_KIND_BM25, vector only is
/// SCORE_KIND_COSINE, both is SCORE_KIND_HYBRID. The fused order is the
/// reciprocal rank fusion value, best first, ties by id.
#[tokio::test]
async fn each_hit_names_the_arms_that_found_it() {
    let w = World::fresh("memory_db_vector_kinds").await;
    let s = s1();
    let both = w
        .embedded(&s, private("zebra zebra zebra", &[]), at(0.0))
        .await;
    let vector_only = w.embedded(&s, private("unrelated", &[]), at(0.3)).await;
    let text_only = w.created(&s, private("zebra crossing sign", &[])).await;

    let found = w
        .search(request(&s, "zebra", 20, at(0.0)))
        .await
        .expect("search");
    let kinds: Vec<(String, ScoreKind)> = found
        .iter()
        .map(|h| {
            (
                h.id.clone(),
                ScoreKind::try_from(h.score_kind).expect("kind"),
            )
        })
        .collect();
    assert_eq!(kinds[0], (both.clone(), ScoreKind::Hybrid));
    let mut rest = kinds[1..].to_vec();
    rest.sort();
    let mut expected = vec![
        (vector_only.clone(), ScoreKind::Cosine),
        (text_only.clone(), ScoreKind::Bm25),
    ];
    expected.sort();
    assert_eq!(rest, expected);
    // Rank 2 in one arm each: the same fused value, so id ascending.
    assert!(kinds[1].0 < kinds[2].0, "{kinds:?}");

    // HYBRID and COSINE carry the fused value; BM25 keeps pg_textsearch's.
    let k = f64::from(RRF_K);
    let hybrid = &found[0];
    assert!(
        (hybrid.score - 2.0 / (k + 1.0)).abs() < 1e-12,
        "{}",
        hybrid.score
    );
    let cosine = found
        .iter()
        .find(|h| h.id == vector_only)
        .expect("cosine hit");
    assert!(
        (cosine.score - 1.0 / (k + 2.0)).abs() < 1e-12,
        "{}",
        cosine.score
    );
    let bm25 = found.iter().find(|h| h.id == text_only).expect("bm25 hit");
    let lexical = w
        .search(request(&s, "zebra", 20, vec![]))
        .await
        .expect("bm25");
    let alone = lexical.iter().find(|h| h.id == text_only).expect("alone");
    assert_eq!(bm25.score, alone.score);
}

/// Each arm returns up to `limit` rows, and the fused answer is cut to
/// `limit` again: two arms that find different rows never answer more.
#[tokio::test]
async fn the_fused_answer_is_cut_to_the_limit() {
    let w = World::fresh("memory_db_vector_limit").await;
    let s = s1();
    let vector_only = w.embedded(&s, private("unrelated", &[]), at(0.0)).await;
    let text_only = w.created(&s, private("zebra", &[])).await;
    // Rank 1 in one arm each: the same fused value, so the lower id wins.
    let first = vector_only.clone().min(text_only.clone());
    let hits = w.hits(request(&s, "zebra", 1, at(0.0))).await;
    assert_eq!(ids(&hits), [first]);
    assert_eq!(w.hits(request(&s, "zebra", 2, at(0.0))).await.len(), 2);
}

/// Without `query_embedding` only the BM25 arm runs, and every hit says so.
#[tokio::test]
async fn without_a_query_vector_every_hit_is_bm25() {
    let w = World::fresh("memory_db_vector_absent").await;
    let s = s1();
    w.embedded(&s, private("zebra one", &[]), at(0.0)).await;
    w.created(&s, private("zebra two", &[])).await;
    let hits = w.hits(request(&s, "zebra", 20, vec![])).await;
    assert_eq!(hits.len(), 2);
    assert!(hits.iter().all(|(_, k)| *k == ScoreKind::Bm25), "{hits:?}");

    // A checkpoint with no vector is ignored.
    let mut req = request(&s, "zebra", 20, vec![]);
    req.query_embedding_checkpoint_sha256 = C2.into();
    assert_eq!(w.hits(req).await, hits);
}

/// A query vector of another width is not refused: the vector arm does not
/// run and the BM25 arm answers alone.
#[tokio::test]
async fn a_query_vector_of_another_width_runs_the_bm25_arm_alone() {
    let w = World::fresh("memory_db_vector_width").await;
    let s = s1();
    w.embedded(&s, private("unrelated", &[]), at(0.0)).await;
    let text = w.created(&s, private("zebra", &[])).await;
    for len in [1, VECTOR_WIDTH - 1, VECTOR_WIDTH + 1, 1024] {
        let hits = w.hits(request(&s, "zebra", 20, vec![0.5; len])).await;
        assert_eq!(hits, [(text.clone(), ScoreKind::Bm25)], "{len}");
    }
}

/// A non-finite query value is INVALID_ARGUMENT; so is a vector with an empty
/// checkpoint.
#[tokio::test]
async fn a_bad_query_vector_is_refused() {
    let w = World::fresh("memory_db_vector_refusals").await;
    let s = s1();
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        let mut v = at(0.0);
        v[9] = bad;
        let err = w
            .search(request(&s, "zebra", 20, v))
            .await
            .expect_err("non-finite");
        assert_eq!(err.code(), Code::InvalidArgument, "{bad}");
        assert!(
            err.message().contains("query_embedding"),
            "{}",
            err.message()
        );
    }
    let mut req = request(&s, "zebra", 20, at(0.0));
    req.query_embedding_checkpoint_sha256 = String::new();
    let err = w.search(req).await.expect_err("no checkpoint");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        err.message().contains("query_embedding_checkpoint_sha256"),
        "{}",
        err.message()
    );
}

/// ADR-1832: the vector read sets `hnsw.iterative_scan = relaxed_order` and
/// `hnsw.ef_search = 200` with SET LOCAL inside its own transaction, and the
/// pooled connection carries neither afterwards.
#[tokio::test]
async fn the_hnsw_settings_are_local_to_the_vector_read() {
    let w = World::with_pool_size("memory_db_vector_settings", 2).await;
    let (inside, after) = search::hnsw_settings_probe(w.db.pool())
        .await
        .expect("probe");
    assert_eq!(
        inside,
        (Some("relaxed_order".to_string()), Some("200".to_string()))
    );
    assert_ne!(
        after.1.as_deref(),
        Some("200"),
        "SET LOCAL ends with the transaction"
    );
    assert_ne!(
        after.0.as_deref(),
        Some("relaxed_order"),
        "SET LOCAL ends with the transaction"
    );
}
