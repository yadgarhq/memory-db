//! `ListEmbeddingWork` and `SetEmbedding` (plan M18, ADR-1639, MO5 (a),
//! MO16 (a)), and `UpdateMemory`'s content-clears-embedding rule.
//!
//! The gate tests drive `list_embedding_work_as` and `set_embedding_as` with
//! the name a handshake would have produced; one test per verb goes through
//! the trait method, which reads the name off the request, with a request
//! that carries no certificate.

mod support;

use prost::Message as _;
use support::memory::*;
use support::World;
use tonic::{Code, Request, Status};
use yadgar_memory_db::caller::MEMORY_CALLER;
use yadgar_memory_db::embedding::{LIST_RESPONSE_BUDGET, VECTOR_WIDTH};
use yadgar_memory_db::pb::yadgar::common::v1::{Scope, ScopeProjectClass, Visibility};
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;
use yadgar_memory_db::service::PAYLOAD_BOUND;

const C1: &str = "1111111111111111111111111111111111111111111111111111111111111111";
const C2: &str = "2222222222222222222222222222222222222222222222222222222222222222";
const MODEL: &str = "sentence-transformers/all-MiniLM-L6-v2";

/// A `Scope` that names no user and states no `owner_reads_own_record`:
/// telemetry only (MO16).
fn telemetry() -> Option<Scope> {
    Some(Scope {
        request_id: "r-embed".into(),
        ..Default::default()
    })
}

/// A vector of the column's width with `1.0` at `axis` and `0.0` elsewhere.
fn axis(axis: usize) -> Vec<f32> {
    let mut v = vec![0.0; VECTOR_WIDTH];
    v[axis] = 1.0;
    v
}

fn list_request(checkpoint: &str, limit: i32) -> ListEmbeddingWorkRequest {
    ListEmbeddingWorkRequest {
        scope: telemetry(),
        checkpoint_sha256: checkpoint.into(),
        limit,
    }
}

fn set_request(id: &str, for_version: u64, checkpoint: &str, v: Vec<f32>) -> SetEmbeddingRequest {
    SetEmbeddingRequest {
        scope: telemetry(),
        id: id.into(),
        for_version,
        checkpoint_sha256: checkpoint.into(),
        model: MODEL.into(),
        embedding: v,
    }
}

trait Embedding {
    async fn work_as(
        &self,
        caller: Option<&str>,
        req: ListEmbeddingWorkRequest,
    ) -> Result<Vec<EmbeddingWork>, Status>;
    async fn work(&self, checkpoint: &str, limit: i32) -> Vec<EmbeddingWork>;
    async fn set_as(&self, caller: Option<&str>, req: SetEmbeddingRequest) -> Result<bool, Status>;
    async fn set_embedding(&self, req: SetEmbeddingRequest) -> Result<bool, Status>;
    async fn stored(&self, id: &str) -> (Option<String>, Option<String>, Option<String>);
    async fn insert_bulk(&self, n: usize, content: &str) -> Vec<String>;
}

impl Embedding for World {
    async fn work_as(
        &self,
        caller: Option<&str>,
        req: ListEmbeddingWorkRequest,
    ) -> Result<Vec<EmbeddingWork>, Status> {
        self.db
            .list_embedding_work_as(caller, Request::new(req))
            .await
            .map(|r| r.into_inner().work)
    }

    async fn work(&self, checkpoint: &str, limit: i32) -> Vec<EmbeddingWork> {
        self.work_as(Some(MEMORY_CALLER), list_request(checkpoint, limit))
            .await
            .expect("ListEmbeddingWork")
    }

    async fn set_as(&self, caller: Option<&str>, req: SetEmbeddingRequest) -> Result<bool, Status> {
        self.db
            .set_embedding_as(caller, Request::new(req))
            .await
            .map(|r| r.into_inner().written)
    }

    async fn set_embedding(&self, req: SetEmbeddingRequest) -> Result<bool, Status> {
        self.set_as(Some(MEMORY_CALLER), req).await
    }

    /// The stored vector as text, its checkpoint and its model, read past
    /// every predicate.
    async fn stored(&self, id: &str) -> (Option<String>, Option<String>, Option<String>) {
        sqlx::query_as(
            "SELECT embedding::text, embedding_checkpoint_sha256, embedding_model \
             FROM memory WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .expect("row")
    }

    /// `n` live PRIVATE rows of `u1` in `P_A`, inserted past the service in
    /// one statement, their ids returned ascending.
    async fn insert_bulk(&self, n: usize, content: &str) -> Vec<String> {
        let mut ids: Vec<String> = (0..n)
            .map(|_| format!("yadgar:memory:{}", uuid::Uuid::now_v7()))
            .collect();
        ids.sort();
        sqlx::query(
            "INSERT INTO memory (id, version, project_id, owner_user_id, visibility, created_by,
                                 updated_by, created_at, updated_at, content)
             SELECT id, 1, $2, $3, $4, $3, $3, now(), now(), $5
             FROM UNNEST($1::text[]) AS t(id)",
        )
        .bind(&ids)
        .bind(P_A)
        .bind(U1)
        .bind(Visibility::Private as i16)
        .bind(content)
        .execute(&self.pool)
        .await
        .expect("bulk insert");
        ids
    }
}

fn ids(work: &[EmbeddingWork]) -> Vec<String> {
    work.iter().map(|w| w.id.clone()).collect()
}

fn private(content: &str) -> Memory {
    with_visibility(
        Memory {
            content: content.into(),
            ..Default::default()
        },
        Visibility::Private,
        "",
    )
}

/// § M18 criterion 2: the unembedded rows and the row embedded under another
/// checkpoint, in id order; not the row embedded under the given one; never a
/// deleted or expired row.
#[tokio::test]
async fn work_is_the_unembedded_and_the_other_checkpoint_rows_in_id_order() {
    let w = World::fresh("memory_db_embedding_work").await;
    let s = s1();
    let mut plain = Vec::new();
    for n in 0..3 {
        plain.push(w.created(&s, private(&format!("plain {n}"))).await);
    }
    let old = w.created(&s, private("old model")).await;
    let current = w.created(&s, private("current model")).await;
    let deleted = w.created(&s, private("deleted")).await;
    let expired = w.created(&s, private("expired")).await;
    assert!(w
        .set_embedding(set_request(&old, 1, C1, axis(0)))
        .await
        .expect("C1"));
    assert!(w
        .set_embedding(set_request(&current, 1, C2, axis(1)))
        .await
        .expect("C2"));
    w.set(&deleted, "deleted_at = now()").await;
    w.set(&expired, "valid_until = now() - INTERVAL '1 second'")
        .await;

    let work = w.work(C2, 10).await;

    let mut expected = plain.clone();
    expected.push(old.clone());
    expected.sort();
    assert_eq!(ids(&work), expected);
    let first = &work[0];
    assert_eq!(first.version, 1);
    assert_eq!(first.content, "plain 0");
}

/// § M18 criterion 3: limit 0 gives 64 and limit 1000 gives 256; a negative
/// limit is refused.
#[tokio::test]
async fn limit_0_gives_64_and_1000_gives_256() {
    let w = World::fresh("memory_db_embedding_limits").await;
    let all = w.insert_bulk(300, "bulk").await;

    let default = w.work(C2, 0).await;
    assert_eq!(default.len(), 64);
    assert_eq!(ids(&default), all[..64]);

    let capped = w.work(C2, 1000).await;
    assert_eq!(capped.len(), 256);
    assert_eq!(ids(&capped), all[..256]);

    assert_eq!(w.work(C2, 5).await.len(), 5);

    let err = w
        .work_as(Some(MEMORY_CALLER), list_request(C2, -1))
        .await
        .expect_err("a negative limit");
    assert_eq!(err.code(), Code::InvalidArgument);
}

/// § M18 criterion 4 (MO16 (a)): a `Scope` that names no user returns every
/// owner's and every project's rows, PRIVATE ones included.
#[tokio::test]
async fn a_scope_naming_no_user_returns_every_owner_and_project() {
    let w = World::fresh("memory_db_embedding_every_owner").await;
    let mut expected = Vec::new();
    for (user, project) in [(U1, P_A), (U1, P_B), (U2, P_A), (U2, P_B)] {
        let scope = scope(user, project, ScopeProjectClass::Org);
        expected.push(
            w.created(&scope, private(&format!("{user} {project}")))
                .await,
        );
        expected.push(
            w.created(
                &scope,
                with_visibility(
                    Memory {
                        content: format!("org {user} {project}"),
                        ..Default::default()
                    },
                    Visibility::Org,
                    "",
                ),
            )
            .await,
        );
    }
    expected.sort();
    assert_eq!(ids(&w.work(C2, 0).await), expected);
}

/// An empty checkpoint is refused before anything is read.
#[tokio::test]
async fn an_empty_checkpoint_is_refused_by_list() {
    let w = World::fresh("memory_db_embedding_list_empty_checkpoint").await;
    let err = w
        .work_as(Some(MEMORY_CALLER), list_request("", 0))
        .await
        .expect_err("an empty checkpoint");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        err.message().contains("checkpoint_sha256"),
        "{}",
        err.message()
    );
}

/// § M18 criterion 5 (MO16 (a)): any other name, and no name, is
/// PERMISSION_DENIED on both verbs, and nothing is written.
#[tokio::test]
async fn a_caller_other_than_memory_is_refused_on_both_verbs() {
    let w = World::fresh("memory_db_embedding_gate").await;
    let id = w.created(&s1(), private("gated")).await;
    let before = w.row_text(&id).await;

    for caller in [
        None,
        Some("gateway-caller"),
        Some("memory"),
        Some("MEMORY-CALLER"),
    ] {
        let err = w
            .work_as(caller, list_request(C2, 0))
            .await
            .expect_err("only memory lists");
        assert_eq!(err.code(), Code::PermissionDenied, "{caller:?}");
        assert!(
            err.message().contains("ListEmbeddingWork"),
            "{}",
            err.message()
        );

        let err = w
            .set_as(caller, set_request(&id, 1, C2, axis(0)))
            .await
            .expect_err("only memory writes");
        assert_eq!(err.code(), Code::PermissionDenied, "{caller:?}");
        assert!(err.message().contains("SetEmbedding"), "{}", err.message());
    }
    // The gate runs before validation: an invalid request is still refused
    // by name, not by its content.
    let err = w
        .set_as(Some("gateway-caller"), set_request(&id, 1, C2, vec![1.0]))
        .await
        .expect_err("gate first");
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(
        w.row_text(&id).await,
        before,
        "a refused call wrote nothing"
    );
}

/// The network path reads the name off the request: a request with no
/// certificate is refused on both verbs.
#[tokio::test]
async fn the_trait_methods_refuse_a_request_with_no_certificate() {
    let w = World::fresh("memory_db_embedding_gate_trait").await;
    let id = w.created(&s1(), private("gated")).await;
    let err =
        w.db.list_embedding_work(Request::new(list_request(C2, 0)))
            .await
            .expect_err("no certificate");
    assert_eq!(err.code(), Code::PermissionDenied);
    let err =
        w.db.set_embedding(Request::new(set_request(&id, 1, C2, axis(0))))
            .await
            .expect_err("no certificate");
    assert_eq!(err.code(), Code::PermissionDenied);
    assert_eq!(w.stored(&id).await, (None, None, None));
}

/// § M18 criterion 6: `written = true`; the row holds the vector, the
/// checkpoint and the model; `version`, `updated_at` and `updated_by` do not
/// change.
#[tokio::test]
async fn set_embedding_at_the_version_writes_and_changes_no_version() {
    let w = World::fresh("memory_db_embedding_set").await;
    let id = w.created(&s1(), private("to embed")).await;
    let meta_before: (i64, String, String) =
        sqlx::query_as("SELECT version, updated_at::text, updated_by FROM memory WHERE id = $1")
            .bind(&id)
            .fetch_one(&w.pool)
            .await
            .expect("row");

    let mut v = axis(3);
    v[4] = -0.25;
    assert!(w
        .set_embedding(set_request(&id, 1, C2, v.clone()))
        .await
        .expect("set"));

    let (vector, checkpoint, model) = w.stored(&id).await;
    let stored: Vec<f32> = vector
        .expect("a vector")
        .trim_matches(|c| c == '[' || c == ']')
        .split(',')
        .map(|x| x.parse().expect("a float"))
        .collect();
    assert_eq!(stored, v);
    assert_eq!(checkpoint.as_deref(), Some(C2));
    assert_eq!(model.as_deref(), Some(MODEL));
    let meta_after: (i64, String, String) =
        sqlx::query_as("SELECT version, updated_at::text, updated_by FROM memory WHERE id = $1")
            .bind(&id)
            .fetch_one(&w.pool)
            .await
            .expect("row");
    assert_eq!(meta_after, meta_before);

    // A repeat converges: same answer, same row.
    let row = w.row_text(&id).await;
    assert!(w
        .set_embedding(set_request(&id, 1, C2, v))
        .await
        .expect("repeat"));
    assert_eq!(w.row_text(&id).await, row);
}

/// § M18 criterion 7: the row moved to version 2, so a vector for version 1
/// is not stored, and the answer is `written = false` with no error.
#[tokio::test]
async fn set_embedding_for_an_old_version_writes_nothing() {
    let w = World::fresh("memory_db_embedding_stale").await;
    let s = s1();
    let id = w.created(&s, private("first")).await;
    w.update(&s, &id, 1, private("second"), &["content"])
        .await
        .expect("edit to version 2");
    let before = w.row_text(&id).await;

    assert!(!w
        .set_embedding(set_request(&id, 1, C2, axis(0)))
        .await
        .expect("answer"));
    assert_eq!(w.row_text(&id).await, before);
    assert!(w
        .set_embedding(set_request(&id, 2, C2, axis(0)))
        .await
        .expect("current"));
}

/// `written = false`, with no error, for a missing, deleted or expired row,
/// and for a `for_version` no row can hold.
#[tokio::test]
async fn set_embedding_on_a_row_that_is_not_live_writes_nothing() {
    let w = World::fresh("memory_db_embedding_not_live").await;
    let s = s1();
    let deleted = w.created(&s, private("deleted")).await;
    let expired = w.created(&s, private("expired")).await;
    w.set(&deleted, "deleted_at = now()").await;
    w.set(&expired, "valid_until = now() - INTERVAL '1 second'")
        .await;
    let missing = "yadgar:memory:00000000-0000-7000-8000-000000000000";

    for id in [deleted.as_str(), expired.as_str(), missing] {
        assert!(!w
            .set_embedding(set_request(id, 1, C2, axis(0)))
            .await
            .expect(id));
    }
    assert_eq!(w.stored(&deleted).await, (None, None, None));
    assert_eq!(w.stored(&expired).await, (None, None, None));

    let live = w.created(&s, private("live")).await;
    for version in [0, u64::MAX, i64::MAX as u64 + 1] {
        assert!(!w
            .set_embedding(set_request(&live, version, C2, axis(0)))
            .await
            .expect("an answer, not an error"));
    }
    assert_eq!(w.stored(&live).await, (None, None, None));
}

/// § M18 criterion 8: a vector whose length is not the column width is
/// INVALID_ARGUMENT naming the width; so are a non-finite value, an empty
/// checkpoint and an empty model. Nothing is written.
#[tokio::test]
async fn set_embedding_refusals() {
    let w = World::fresh("memory_db_embedding_refusals").await;
    let id = w.created(&s1(), private("refused")).await;
    let before = w.row_text(&id).await;

    for len in [0, VECTOR_WIDTH - 1, VECTOR_WIDTH + 1, 1024] {
        let err = w
            .set_embedding(set_request(&id, 1, C2, vec![0.5; len]))
            .await
            .expect_err("wrong width");
        assert_eq!(err.code(), Code::InvalidArgument, "{len}");
        assert!(err.message().contains("384"), "{}", err.message());
    }
    for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        let mut v = axis(0);
        v[7] = bad;
        let err = w
            .set_embedding(set_request(&id, 1, C2, v))
            .await
            .expect_err("non-finite");
        assert_eq!(err.code(), Code::InvalidArgument, "{bad}");
    }
    let err = w
        .set_embedding(set_request(&id, 1, "", axis(0)))
        .await
        .expect_err("empty checkpoint");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        err.message().contains("checkpoint_sha256"),
        "{}",
        err.message()
    );
    let mut no_model = set_request(&id, 1, C2, axis(0));
    no_model.model = String::new();
    let err = w.set_embedding(no_model).await.expect_err("empty model");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(err.message().contains("model"), "{}", err.message());
    let mut nul = set_request(&id, 1, C2, axis(0));
    nul.model = "a\0b".into();
    let err = w.set_embedding(nul).await.expect_err("U+0000");
    assert_eq!(err.code(), Code::InvalidArgument);

    assert_eq!(w.row_text(&id).await, before);
}

/// § M18 criterion 9: `UpdateMemory(mask ["content"])` clears the vector, its
/// checkpoint and its model, so the row returns to the work list; mask
/// `["is_anchor"]` leaves them.
#[tokio::test]
async fn a_content_edit_clears_the_embedding_and_an_anchor_edit_does_not() {
    let w = World::fresh("memory_db_embedding_update_clears").await;
    let s = s1();
    let anchored = w.created(&s, private("anchor me")).await;
    let edited = w.created(&s, private("edit me")).await;
    for id in [&anchored, &edited] {
        assert!(w
            .set_embedding(set_request(id, 1, C2, axis(0)))
            .await
            .expect("set"));
    }
    assert!(w.work(C2, 0).await.is_empty());

    let anchor = Memory {
        is_anchor: true,
        ..private("anchor me")
    };
    w.update(&s, &anchored, 1, anchor, &["is_anchor"])
        .await
        .expect("anchor");
    let (vector, checkpoint, model) = w.stored(&anchored).await;
    assert!(vector.is_some());
    assert_eq!(checkpoint.as_deref(), Some(C2));
    assert_eq!(model.as_deref(), Some(MODEL));

    w.update(&s, &edited, 1, private("edited"), &["content"])
        .await
        .expect("edit");
    assert_eq!(w.stored(&edited).await, (None, None, None));
    let work = w.work(C2, 0).await;
    assert_eq!(ids(&work), std::slice::from_ref(&edited));
    assert_eq!(work[0].version, 2);
    assert_eq!(work[0].content, "edited");
}

/// The response stays within 4,194,304 bytes as the longest id-ordered prefix
/// that fits: the next row would not have fitted.
#[tokio::test]
async fn work_is_the_longest_prefix_within_the_response_budget() {
    let w = World::fresh("memory_db_embedding_budget").await;
    // Three rows of 1.5 MiB: two fit in 4 MiB, the third does not.
    let ids_in = w.insert_bulk(3, &"x".repeat(1_572_864)).await;

    let work = w.work(C2, 0).await;
    assert_eq!(ids(&work), ids_in[..2]);
    let response = ListEmbeddingWorkResponse { work: work.clone() };
    assert!(response.encoded_len() <= LIST_RESPONSE_BUDGET);
    let with_next = ListEmbeddingWorkResponse {
        work: [
            work,
            vec![EmbeddingWork {
                id: ids_in[2].clone(),
                version: 1,
                content: "x".repeat(1_572_864),
            }],
        ]
        .concat(),
    };
    assert!(with_next.encoded_len() > LIST_RESPONSE_BUDGET);
}

/// A first row that does not fit alone is returned with its content cut to
/// the longest UTF-8 prefix that fits, never RESOURCE_EXHAUSTED.
#[tokio::test]
async fn a_first_row_too_large_alone_comes_back_cut() {
    let w = World::fresh("memory_db_embedding_cut").await;
    // A content at the payload bound, of 3-byte characters with one 1-byte
    // character first, so a byte cut can land inside a character.
    let mut content = String::from("a");
    while content.len() + 3 <= PAYLOAD_BOUND {
        content.push('€');
    }
    let id = w.created(&s1(), private(&content)).await;
    w.insert_bulk(1, "after").await;

    let work = w.work(C2, 0).await;
    assert_eq!(work.len(), 1);
    assert_eq!(work[0].id, id);
    assert!(content.starts_with(&work[0].content));
    assert!(work[0].content.len() < content.len());
    let response = ListEmbeddingWorkResponse { work: work.clone() };
    assert!(response.encoded_len() <= LIST_RESPONSE_BUDGET);
    // The longest prefix: one more character would not fit.
    let mut longer = work[0].clone();
    longer.content = content[..work[0].content.len() + 3].to_string();
    let response = ListEmbeddingWorkResponse { work: vec![longer] };
    assert!(response.encoded_len() > LIST_RESPONSE_BUDGET);
}

/// ListEmbeddingWork is a read: it changes no heat and no version.
#[tokio::test]
async fn list_writes_nothing() {
    let w = World::fresh("memory_db_embedding_list_reads").await;
    let id = w.created(&s1(), private("read me")).await;
    let before = w.row_text(&id).await;
    assert_eq!(w.work(C2, 0).await.len(), 1);
    assert_eq!(w.row_text(&id).await, before);
}
