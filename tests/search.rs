//! `SearchMemories`, the BM25 arm (M11 of `plans/the-memory-module.md`,
//! ADR-1638, ADR-1825).
//!
//! Every test runs against a real PostgreSQL with pg_textsearch: the fixture
//! creates the extension, as the chart does (ADR-1821), and migration 3 builds
//! the `bm25` index on `content`.

mod support;

use support::memory::*;
use support::World;
use tonic::{Code, Request, Status};
use yadgar_memory_db::pb::yadgar::common::v1::{Scope, ScopeProjectClass, Visibility};
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;
use yadgar_memory_db::pb::yadgar::tag::v1::TagIdSet;
use yadgar_memory_db::project_arm::ProjectArm;

const T3: &str = "yadgar:tag:0192f3c1-8a4e-7c2d-9b11-5f0e7a3d84c8";

/// A search with nothing but the scope, the query and the limit set.
fn request(scope: &Scope, query: &str, limit: i32) -> SearchMemoriesRequest {
    SearchMemoriesRequest {
        scope: Some(scope.clone()),
        query_text: query.into(),
        limit,
        ..Default::default()
    }
}

/// A memory of `content` with `tags`, PRIVATE to its creator.
fn text(content: &str, tags: &[&str]) -> Memory {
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

/// The search call, and the ids it returned, in order.
trait Search {
    async fn search(&self, req: SearchMemoriesRequest) -> Result<Vec<MemoryHit>, Status>;
    async fn ids(&self, req: SearchMemoriesRequest) -> Vec<String>;
}

impl Search for World {
    async fn search(&self, req: SearchMemoriesRequest) -> Result<Vec<MemoryHit>, Status> {
        self.db
            .search_memories(Request::new(req))
            .await
            .map(|r| r.into_inner().hits)
    }

    async fn ids(&self, req: SearchMemoriesRequest) -> Vec<String> {
        self.search(req)
            .await
            .expect("search")
            .into_iter()
            .map(|h| h.id)
            .collect()
    }
}

/// `n` rows owned by `u1` in `P_A`, PRIVATE, each content `content`, inserted
/// past the service in one statement.
async fn seed(world: &World, n: i32, content: &str) {
    sqlx::query(
        "INSERT INTO memory (id, version, project_id, owner_user_id, visibility, created_by, \
         updated_by, created_at, updated_at, content) \
         SELECT 'yadgar:memory:seed-' || lpad(i::text, 6, '0'), 1, $1, $2, $3, $2, $2, now(), \
         now(), $4 FROM generate_series(1, $5) AS i",
    )
    .bind(P_A)
    .bind(U1)
    .bind(Visibility::Private as i16)
    .bind(content)
    .bind(n)
    .execute(&world.pool)
    .await
    .expect("seed");
}

#[tokio::test]
async fn borrow_finds_the_rust_record_and_not_the_python_one() {
    let w = World::fresh("memory_db_search_borrow").await;
    let c1 = w.created(&s1(), text("rust borrow checker", &[])).await;
    let c2 = w.created(&s1(), text("python gil", &[])).await;
    let ids = w.ids(request(&s1(), "borrow", 0)).await;
    assert_eq!(ids, [c1]);
    assert!(!ids.contains(&c2));
}

#[tokio::test]
async fn an_identifier_in_the_content_is_found() {
    let w = World::fresh("memory_db_search_identifier").await;
    let hit = w
        .created(
            &s1(),
            text("rustc says error E0425: cannot find value", &[]),
        )
        .await;
    w.created(&s1(), text("python gil", &[])).await;
    assert_eq!(w.ids(request(&s1(), "E0425", 0)).await, [hit]);
}

/// The read predicate is `Readable::push`'s: another user's PRIVATE record,
/// a soft-deleted record, an expired one and one in another project never
/// match. The caller's own live record is the control.
#[tokio::test]
async fn out_of_reach_deleted_and_expired_matches_are_not_returned() {
    let w = World::fresh("memory_db_search_reach").await;
    let own = w.created(&s1(), text("borrow mine", &[])).await;
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    let private = w.created(&u2, text("borrow theirs", &[])).await;
    let deleted = w.created(&s1(), text("borrow deleted", &[])).await;
    w.set(&deleted, "deleted_at = now()").await;
    let expired = w.created(&s1(), text("borrow expired", &[])).await;
    w.set(&expired, "valid_until = now() - INTERVAL '1 second'")
        .await;
    let elsewhere = scope(U1, P_B, ScopeProjectClass::Org);
    w.created(&elsewhere, text("borrow elsewhere", &[])).await;

    assert_eq!(w.ids(request(&s1(), "borrow", 0)).await, [own]);
    assert_eq!(
        w.ids(request(&u2, "borrow", 0)).await,
        [private],
        "u2 reads its own PRIVATE record"
    );
}

/// A PROJECT record is readable by members of its project while the PROJECT
/// arm is on (MO17), the same reach as `GetMemory`.
#[tokio::test]
async fn a_project_record_of_another_user_matches_under_the_project_arm() {
    let w = World::fresh("memory_db_search_project_arm").await;
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    let shared = w
        .created(
            &u2,
            with_visibility(text("borrow shared", &[]), Visibility::Project, ""),
        )
        .await;
    assert_eq!(w.ids(request(&s1(), "borrow", 0)).await, [shared]);
}

/// With the PROJECT arm OFF (either `projectValidation` knob `counting`), a
/// PROJECT record reads as owner-only: search follows the service's arm, never
/// a hard-coded one.
#[tokio::test]
async fn a_project_record_of_another_user_does_not_match_with_the_arm_off() {
    let w = World::with_arm("memory_db_search_project_arm_off", ProjectArm::Off).await;
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    let shared = w
        .created(
            &u2,
            with_visibility(text("borrow shared", &[]), Visibility::Project, ""),
        )
        .await;
    assert!(w.ids(request(&s1(), "borrow", 0)).await.is_empty());
    assert_eq!(
        w.ids(request(&u2, "borrow", 0)).await,
        [shared],
        "the owner still reads it"
    );
}

/// The PROJECT arm is pinned to `scope.project_id`, not to the read set: a
/// PROJECT record of another user in `P_B` does not match a caller whose read
/// set is `{P_A, P_B}` and whose project is `P_A`.
#[tokio::test]
async fn a_project_record_in_another_project_of_the_read_set_does_not_match() {
    let w = World::fresh("memory_db_search_project_pinned").await;
    let u2_b = scope(U2, P_B, ScopeProjectClass::Org);
    w.created(
        &u2_b,
        with_visibility(text("borrow in b", &[]), Visibility::Project, ""),
    )
    .await;
    let reader = Scope {
        project_ids: vec![P_A.into(), P_B.into()],
        ..s1()
    };
    assert!(w.ids(request(&reader, "borrow", 0)).await.is_empty());
    let in_b = Scope {
        project_id: P_B.into(),
        project_ids: vec![P_A.into(), P_B.into()],
        ..s1()
    };
    assert_eq!(
        w.ids(request(&in_b, "borrow", 0)).await.len(),
        1,
        "the control: a member of P_B reads it"
    );
}

#[tokio::test]
async fn an_excluded_id_is_not_returned() {
    let w = World::fresh("memory_db_search_exclude").await;
    let c1 = w.created(&s1(), text("borrow one", &[])).await;
    let c3 = w.created(&s1(), text("borrow three", &[])).await;
    let req = SearchMemoriesRequest {
        exclude_ids: vec![c1.clone()],
        ..request(&s1(), "borrow", 0)
    };
    assert_eq!(w.ids(req).await, [c3]);
}

/// One set is an OR over its ids; two sets are an AND; an empty set matches
/// nothing (proto v6.1.0, ADR-1799).
#[tokio::test]
async fn require_tags_keeps_records_holding_an_id_of_every_set() {
    let w = World::fresh("memory_db_search_tags").await;
    let a = w.created(&s1(), text("borrow a", &[T1])).await;
    let b = w.created(&s1(), text("borrow b", &[T2])).await;
    let ab = w.created(&s1(), text("borrow ab", &[T1, T2])).await;
    w.created(&s1(), text("borrow c", &[T3])).await;
    w.created(&s1(), text("borrow none", &[])).await;
    let set = |ids: &[&str]| TagIdSet {
        ids: ids.iter().map(|t| (*t).to_string()).collect(),
    };
    let with = |sets: Vec<TagIdSet>| SearchMemoriesRequest {
        require_tags: sets,
        ..request(&s1(), "borrow", 0)
    };

    let mut one_set = w.ids(with(vec![set(&[T1, T2])])).await;
    one_set.sort();
    let mut expected = vec![a, b, ab.clone()];
    expected.sort();
    assert_eq!(one_set, expected);

    assert_eq!(w.ids(with(vec![set(&[T1]), set(&[T2])])).await, [ab]);
    assert!(w.ids(with(vec![set(&[])])).await.is_empty());
}

#[tokio::test]
async fn limit_0_returns_20_and_limit_1000_returns_200() {
    let w = World::fresh("memory_db_search_limit").await;
    seed(&w, 250, "borrow checker").await;
    assert_eq!(w.ids(request(&s1(), "borrow", 0)).await.len(), 20);
    assert_eq!(w.ids(request(&s1(), "borrow", 1000)).await.len(), 200);
    assert_eq!(w.ids(request(&s1(), "borrow", 7)).await.len(), 7);
}

/// A three-byte character straddles byte 1,024, so the longest valid prefix
/// is 1,022 bytes: a cut at 1,024 would split it.
#[tokio::test]
async fn the_snippet_is_at_most_1024_bytes_of_valid_utf8() {
    let w = World::fresh("memory_db_search_snippet").await;
    let mut content = format!("borrow {}", "a".repeat(1015));
    content.push('€');
    content.push_str(&"b".repeat(5_000 - content.len()));
    assert_eq!(content.len(), 5_000);
    w.created(&s1(), text(&content, &[])).await;

    let hits = w.search(request(&s1(), "borrow", 0)).await.expect("search");
    let snippet = &hits[0].snippet;
    assert!(snippet.len() <= 1024);
    assert_eq!(
        snippet.len(),
        1022,
        "the longest prefix that is valid UTF-8"
    );
    assert!(std::str::from_utf8(snippet.as_bytes()).is_ok());
    assert!(content.starts_with(snippet.as_str()));
}

/// All ASCII, so every byte is a boundary: the snippet is exactly 1,024 bytes.
#[tokio::test]
async fn an_ascii_snippet_is_exactly_1024_bytes() {
    let w = World::fresh("memory_db_search_snippet_ascii").await;
    let content = format!("borrow {}", "a".repeat(5_000 - 7));
    assert_eq!(content.len(), 5_000);
    w.created(&s1(), text(&content, &[])).await;
    let hits = w.search(request(&s1(), "borrow", 0)).await.expect("search");
    assert_eq!(hits[0].snippet.len(), 1024);
    assert_eq!(hits[0].snippet, content[..1024]);
}

#[tokio::test]
async fn a_short_content_is_its_own_snippet() {
    let w = World::fresh("memory_db_search_snippet_short").await;
    w.created(&s1(), text("rust borrow checker", &[])).await;
    let hits = w.search(request(&s1(), "borrow", 0)).await.expect("search");
    assert_eq!(hits[0].snippet, "rust borrow checker");
}

/// 25 matches, five term frequencies, so scores both differ and tie: the
/// order is best score first, ties by id ascending, and every score is > 0.
#[tokio::test]
async fn hits_come_best_first_ties_by_id_and_every_score_is_positive() {
    let w = World::fresh("memory_db_search_order").await;
    for i in 0..25 {
        let content = format!("{} filler words here", "borrow ".repeat(i % 5 + 1));
        w.created(&s1(), text(&content, &[])).await;
    }
    let hits = w.search(request(&s1(), "borrow", 0)).await.expect("search");
    assert_eq!(hits.len(), 20);
    let all = w
        .search(request(&s1(), "borrow", 25))
        .await
        .expect("search");
    assert_eq!(all.len(), 25);
    for pair in all.windows(2) {
        assert!(pair[0].score >= pair[1].score, "{pair:?}");
        if pair[0].score == pair[1].score {
            assert!(pair[0].id < pair[1].id, "ties by id ascending: {pair:?}");
        }
    }
    assert!(all.iter().all(|h| h.score > 0.0), "{all:?}");
    assert!(all[0].score > all[24].score, "the frequencies score apart");
}

/// `<@>` is lower for a better match; `MemoryHit.score` is its negation.
#[tokio::test]
async fn the_score_is_the_negated_bm25_distance() {
    let w = World::fresh("memory_db_search_negated").await;
    let id = w.created(&s1(), text("rust borrow checker", &[])).await;
    w.created(&s1(), text("python gil", &[])).await;
    let raw: f64 = sqlx::query_scalar(
        "SELECT fa_norm(content) <@> to_bm25query(fa_norm('borrow'), 'memory_bm25_english') \
         FROM memory \
         WHERE id = $1",
    )
    .bind(&id)
    .fetch_one(&w.pool)
    .await
    .expect("raw score");
    assert!(raw < 0.0, "pg_textsearch scores a match below 0: {raw}");
    let hits = w.search(request(&s1(), "borrow", 0)).await.expect("search");
    assert_eq!(hits[0].id, id);
    assert_eq!(hits[0].score, -raw);
}

#[tokio::test]
async fn a_hit_carries_its_stored_tag_ids() {
    let w = World::fresh("memory_db_search_hit_tags").await;
    w.created(&s1(), text("rust borrow checker", &[T1, T2]))
        .await;
    let hits = w.search(request(&s1(), "borrow", 0)).await.expect("search");
    assert_eq!(hits[0].tags, [T1, T2]);
}

/// A read: no row and no claim changes, heat included.
#[tokio::test]
async fn search_writes_nothing() {
    let w = World::fresh("memory_db_search_no_write").await;
    let id = w.created(&s1(), text("rust borrow checker", &[])).await;
    let before = w.row_text(&id).await;
    let claims = |w: &World| {
        let pool = w.pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM memory_write")
                .fetch_one(&pool)
                .await
                .expect("claims")
        }
    };
    let claims_before = claims(&w).await;
    for _ in 0..3 {
        assert_eq!(
            w.ids(request(&s1(), "borrow", 0)).await,
            std::slice::from_ref(&id)
        );
    }
    assert_eq!(w.row_text(&id).await, before, "heat and version unchanged");
    assert_eq!(claims(&w).await, claims_before);
}

#[tokio::test]
async fn a_query_with_no_match_returns_no_hits() {
    let w = World::fresh("memory_db_search_none").await;
    w.created(&s1(), text("python gil", &[])).await;
    assert!(w.ids(request(&s1(), "borrow", 0)).await.is_empty());
}

// ── Persian normalisation (ADR-1895) ────────────────────────────────────────
//
// The index is `bm25 ((fa_norm(content)))` and the query goes through the same
// `fa_norm`. Each test below puts the plain form in the content and the variant
// in the query, so it needs BOTH sides normalised: an index over raw content,
// or a query passed raw, misses.

/// ZWNJ, U+200C: Persian writes a plural suffix joined by it.
const ZWNJ: char = '\u{200c}';

/// A ZWNJ plural in the query finds the memory that holds the base form:
/// «کتاب‌ها» (books) finds «کتاب» (book).
#[tokio::test]
async fn a_zwnj_plural_query_finds_the_base_form() {
    let w = World::fresh("memory_db_search_fa_zwnj").await;
    let hit = w.created(&s1(), text("کتاب جدید روی میز", &[])).await;
    w.created(&s1(), text("python gil", &[])).await;
    let plural = format!("کتاب{ZWNJ}ها");
    assert_eq!(w.ids(request(&s1(), &plural, 0)).await, [hit]);
}

/// Arabic yeh (U+064A) and kaf (U+0643) in the query find the Persian yeh
/// (U+06CC) and keheh (U+06A9) in the content: «كليد» finds «کلید» (key).
#[tokio::test]
async fn an_arabic_yeh_and_kaf_query_finds_the_persian_letters() {
    let w = World::fresh("memory_db_search_fa_yeh_kaf").await;
    let hit = w.created(&s1(), text("کلید سرور عوض شد", &[])).await;
    w.created(&s1(), text("python gil", &[])).await;
    assert_eq!(w.ids(request(&s1(), "كليد", 0)).await, [hit]);
}

/// The other direction, which only the index side's `fa_norm` covers: a ZWNJ
/// plural in the content is found by the base form in the query.
#[tokio::test]
async fn a_base_form_query_finds_a_zwnj_plural_in_the_content() {
    let w = World::fresh("memory_db_search_fa_zwnj_content").await;
    let hit = w
        .created(&s1(), text(&format!("کتاب{ZWNJ}ها روی میز"), &[]))
        .await;
    w.created(&s1(), text("python gil", &[])).await;
    assert_eq!(w.ids(request(&s1(), "کتاب", 0)).await, [hit]);
}

/// Persian digits in the query find ASCII digits in the content.
#[tokio::test]
async fn persian_digits_in_the_query_find_ascii_digits() {
    let w = World::fresh("memory_db_search_fa_digits").await;
    let hit = w.created(&s1(), text("port 5432 is open", &[])).await;
    w.created(&s1(), text("port 8080 is open", &[])).await;
    assert_eq!(w.ids(request(&s1(), "۵۴۳۲", 0)).await, [hit]);
}

/// English keeps the `english` configuration's stemming through `fa_norm`:
/// «caching servers» finds «cache server».
#[tokio::test]
async fn english_stemming_is_unchanged_under_fa_norm() {
    let w = World::fresh("memory_db_search_fa_english").await;
    let hit = w
        .created(&s1(), text("the cache server restarted", &[]))
        .await;
    w.created(&s1(), text("python gil", &[])).await;
    assert_eq!(w.ids(request(&s1(), "caching servers", 0)).await, [hit]);
}

/// The `< 0` guard holds over the normalised expression: a Farsi row that
/// shares no term with the query is never returned, however few rows match.
#[tokio::test]
async fn a_farsi_row_without_the_term_is_not_returned() {
    let w = World::fresh("memory_db_search_fa_guard").await;
    w.created(&s1(), text("سرور پایگاه داده", &[])).await;
    let plural = format!("کتاب{ZWNJ}ها");
    assert!(w.ids(request(&s1(), &plural, 0)).await.is_empty());
}

/// Migration 7's `fa_norm` gives what the measured function gave (docs
/// 995c095, measurements/memory-bm25-language-2026-12-30/run.py), on a text
/// holding every character a rule touches. The reference is run.py's text
/// verbatim, created here under another name: the migration spells the same
/// rules with literal characters, because the argocd E4 lexer refuses `$` and
/// a backslash in a string.
#[tokio::test]
async fn fa_norm_matches_the_measured_function() {
    let w = World::fresh("memory_db_search_fa_norm_ref").await;
    sqlx::raw_sql(
        "CREATE FUNCTION fa_norm_ref(t text) RETURNS text LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$ \
         SELECT replace(regexp_replace(regexp_replace(translate(t, 'يكۀأإ٠١٢٣٤٥٦٧٨٩۰۱۲۳۴۵۶۷۸۹', \
         'یکهاا01234567890123456789'), '[\\u064B-\\u0652\\u0640]', '', 'g'), \
         '[\\u060C\\u061B\\u061F\\u00AB\\u00BB]', ' ', 'g'), E'\\u200c', ' ') $$",
    )
    .execute(&w.pool)
    .await
    .expect("reference function");
    let marks: String = (0x064B..=0x0652u32)
        .chain([0x0640])
        .filter_map(char::from_u32)
        .collect();
    let input = format!(
        "يك ۀ أإ ٠١٢٣٤٥٦٧٨٩ ۰۱۲۳۴۵۶۷۸۹ ب{marks}ب «نقل»،قول؛سوال؟ کتاب{ZWNJ}ها ASCII text 42 ؤئء"
    );
    let (ours, reference): (String, String) = sqlx::query_as("SELECT fa_norm($1), fa_norm_ref($1)")
        .bind(&input)
        .fetch_one(&w.pool)
        .await
        .expect("both");
    assert_eq!(ours, reference, "input {input:?}");
    assert!(!ours.contains(ZWNJ), "{ours:?}");
    assert!(ours.contains("یک"), "{ours:?}");
}

/// The refusals memory.proto states, each before anything is read.
#[tokio::test]
async fn out_of_contract_requests_are_invalid_argument() {
    let w = World::fresh("memory_db_search_refusals").await;
    let refused = [
        ("a negative limit", request(&s1(), "borrow", -1)),
        ("an empty query", request(&s1(), "", 0)),
        ("a 4,097-byte query", request(&s1(), &"q".repeat(4097), 0)),
        ("a U+0000 in the query", request(&s1(), "bor\0row", 0)),
        (
            "a U+0000 in an excluded id",
            SearchMemoriesRequest {
                exclude_ids: vec!["yadgar:memory:\0x".into()],
                ..request(&s1(), "borrow", 0)
            },
        ),
        (
            "a U+0000 in a tag set",
            SearchMemoriesRequest {
                require_tags: vec![TagIdSet {
                    ids: vec!["yadgar:tag:\0x".into()],
                }],
                ..request(&s1(), "borrow", 0)
            },
        ),
        (
            "33 tag sets",
            SearchMemoriesRequest {
                require_tags: vec![
                    TagIdSet {
                        ids: vec![T1.into()]
                    };
                    33
                ],
                ..request(&s1(), "borrow", 0)
            },
        ),
        (
            "501 excluded ids",
            SearchMemoriesRequest {
                exclude_ids: vec!["yadgar:memory:x".into(); 501],
                ..request(&s1(), "borrow", 0)
            },
        ),
        (
            "no scope",
            SearchMemoriesRequest {
                scope: None,
                ..request(&s1(), "borrow", 0)
            },
        ),
        (
            "an unstated owner_reads_own_record",
            request(
                &Scope {
                    owner_reads_own_record: None,
                    ..s1()
                },
                "borrow",
                0,
            ),
        ),
    ];
    for (what, req) in refused {
        let err = w.search(req).await.expect_err(what);
        assert_eq!(err.code(), Code::InvalidArgument, "{what}: {err:?}");
    }
}

/// Each bound is inclusive.
#[tokio::test]
async fn the_bounds_themselves_are_accepted() {
    let w = World::fresh("memory_db_search_bounds").await;
    let ok = [
        request(&s1(), &"q".repeat(4096), 0),
        SearchMemoriesRequest {
            require_tags: vec![
                TagIdSet {
                    ids: vec![T1.into()]
                };
                32
            ],
            ..request(&s1(), "borrow", 0)
        },
        SearchMemoriesRequest {
            exclude_ids: vec!["yadgar:memory:x".into(); 500],
            ..request(&s1(), "borrow", 0)
        },
    ];
    for req in ok {
        w.search(req).await.expect("at the bound");
    }
}
