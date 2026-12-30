//! `SearchMemories`: the BM25 arm (M11, ADR-1638, ADR-1825), the vector arm
//! and their fusion (M18, ADR-1832, MO7 (a)).
//!
//! Each arm is one statement on [`Readable::push`] like every other read, so a
//! search reaches exactly what `GetMemory` reaches: the project axis, the D12
//! ladder with the PROJECT arm (MO17), ADR-0522's arm, and the expiry and
//! tombstone filter. A row out of reach is never scored and then dropped; it is
//! never fetched. `exclude_ids` and `require_tags` filter both arms alike.
//!
//! **THE BM25 ARM IS ADR-1825's, OVER ADR-1895's NORMALISED EXPRESSION.**
//!
//! ```sql
//! -- q = to_bm25query(fa_norm($text), 'memory_bm25_english')
//! WHERE <read predicate> AND (fa_norm(content) <@> q) < 0
//! ORDER BY fa_norm(content) <@> q, id LIMIT k
//! ```
//!
//! - The index is `bm25 ((fa_norm(content)))` in `english` (migration 9), and
//!   the query text passes through the same `fa_norm` (migration 7): a ZWNJ
//!   plural, an Arabic yeh or kaf, or a Persian digit matches on either side.
//! - pg_textsearch's `<@>` is negative for a match and lower for a better one.
//!   The guard `< 0` keeps a non-matching row (score 0) out whatever plan the
//!   planner picks: the BM25 index scan returns matches only, but a plan
//!   without it scores every visible row.
//! - The BM25 score is `-(fa_norm(content) <@> q)`, above 0 and higher for a better
//!   match, as memory.proto states.
//! - `id` breaks ties, ascending (memory.proto).
//! - pg_textsearch's settings stay at their defaults.
//!
//! **THE VECTOR ARM IS ADR-1832's**, and runs only when `query_embedding` has
//! the column's width ([`VECTOR_WIDTH`]); another width answers with the BM25
//! arm alone, never a refusal (memory.proto).
//!
//! ```sql
//! WITH v AS MATERIALIZED (
//!   SELECT ..., embedding <=> q AS distance FROM memory
//!   WHERE <read predicate> AND embedding_checkpoint_sha256 = c
//!   ORDER BY embedding <=> q LIMIT k)
//! SELECT ... FROM v ORDER BY distance, id
//! ```
//!
//! - Only a row embedded under the query's checkpoint is a candidate
//!   (ADR-1664): a vector from another model is never compared.
//! - `hnsw.iterative_scan = relaxed_order` and `hnsw.ef_search = 200` are set
//!   with `SET LOCAL` inside the read's own transaction, never on the pooled
//!   session. Relaxed order can return rows slightly out of order, so the
//!   outer query sorts the materialized top-k by distance again.
//!
//! **THE ARMS FUSE BY RECIPROCAL RANK FUSION** (MO7 (a)). Each arm returns at
//! most `limit` rows. A row's fused value is the sum, over the arms that found
//! it, of `1 / (RRF_K + rank)`, rank counted from 1. Hits are ordered by the
//! fused value, best first, ties by id ascending, and cut to `limit`.
//! `score_kind` names the arms that found the hit: BM25, COSINE, or HYBRID for
//! both. A COSINE or HYBRID hit's `score` is its fused value; a BM25 hit keeps
//! pg_textsearch's score, as memory.proto defines each kind. With no vector
//! arm the fused order is the BM25 order, so the answer is M11's.
//!
//! A read: nothing is written, heat included (no bump on read).
//!
//! [`Readable::push`]: crate::sql::Readable::push

use std::collections::HashMap;

use sqlx::postgres::PgRow;
use sqlx::{PgPool, Postgres, Row as _, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;

use crate::embedding::{finite, VECTOR_WIDTH};
use crate::pb::yadgar::memory::v1::*;
use crate::pb::yadgar::recall::v1::ScoreKind;
use crate::pb::yadgar::tag::v1::TagIdSet;
use crate::service::MemoryDb;
use crate::sql::{
    engine, fetch_all, internal, no_nul, retrying, scope_of, Builder, Failure, Reach, Readable,
};
use crate::txn;

/// Migration 9's index (migration 3's name): `to_bm25query` names the index
/// it scores against.
pub const BM25_INDEX: &str = "memory_bm25_english";
/// Migration 5's index, the one the vector arm reads.
pub const HNSW_INDEX: &str = "memory_embedding_hnsw";

/// The bounds memory.proto states on `SearchMemoriesRequest`.
const MAX_QUERY_BYTES: usize = 4096; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const DEFAULT_LIMIT: i32 = 20; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const MAX_LIMIT: i32 = 200; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const MAX_EXCLUDE_IDS: usize = 500; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const MAX_TAG_SETS: usize = 32; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
/// `MemoryHit.snippet`: the longest UTF-8 prefix of `content` of at most this
/// many BYTES.
const SNIPPET_BYTES: usize = 1024; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.

/// Reciprocal rank fusion's constant: a hit at rank `r` in one arm adds
/// `1 / (RRF_K + r)`. 60 is the value of the method's paper (Cormack, Clarke
/// and Buettcher, 2009), and the one the old engine fused with.
pub const RRF_K: i32 = 60; // ADR-0569-EXCEPTION(CC): ruled by MO7 (a) (reciprocal rank fusion), not a tunable.
/// `hnsw.ef_search` on every vector read.
const HNSW_EF_SEARCH: i32 = 200; // ADR-0569-EXCEPTION(CC): ruled by ADR-1832, not a tunable.
/// `hnsw.iterative_scan` on every vector read.
const HNSW_ITERATIVE_SCAN: &str = "relaxed_order"; // ADR-0569-EXCEPTION(CC): ruled by ADR-1832, not a tunable.

impl MemoryDb {
    pub(crate) async fn search(
        &self,
        req: SearchMemoriesRequest,
        deadline: Deadline,
    ) -> Result<SearchMemoriesResponse, Status> {
        let scope = scope_of(&req.scope)?;
        query_text(&req.query_text)?;
        let limit = limit(req.limit)?;
        exclude_ids(&req.exclude_ids)?;
        tag_sets(&req.require_tags)?;
        let vector = query_vector(&req)?;
        let reach = Reach::read(scope, self.project_arm)?;
        let readable = reach.readable()?;

        let bm25_arm = || lexical(&readable, &req, limit);
        let hits = match vector {
            None => {
                let found = fetch_all(&self.pool, deadline, bm25_arm).await?;
                fuse(&found, &[], limit)?
            }
            Some(vector) => {
                let vector_arm = || nearest(&readable, &req, &vector, limit);
                let (found, near) = retrying(deadline, || {
                    self.both_arms(&bm25_arm, &vector_arm, deadline)
                })
                .await?;
                fuse(&found, &near, limit)?
            }
        };
        Ok(SearchMemoriesResponse { hits })
    }

    /// Both arms in one transaction, the vector arm's settings set LOCAL to
    /// it.
    async fn both_arms(
        &self,
        lexical: &impl Fn() -> Builder,
        nearest: &impl Fn() -> Builder,
        deadline: Deadline,
    ) -> Result<(Vec<PgRow>, Vec<PgRow>), Failure> {
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut tx = vector_transaction(&mut held, deadline).await?;
        let near = nearest()
            .build()
            .fetch_all(&mut *tx)
            .await
            .map_err(engine)?;
        let found = lexical()
            .build()
            .fetch_all(&mut *tx)
            .await
            .map_err(engine)?;
        tx.commit().await.map_err(engine)?;
        Ok((found, near))
    }
}

/// A transaction on `held` with ADR-1832's HNSW settings, set with `SET
/// LOCAL` so they end with it.
///
/// `begin_write` for the `BEGIN` it guards and the `lock_timeout` it sets: a
/// read takes no row lock, but the timeout still bounds a wait behind a
/// migration's table lock.
async fn vector_transaction(
    held: &mut txn::Held,
    deadline: Deadline,
) -> Result<Transaction<'_, Postgres>, Failure> {
    let mut tx = held.begin_write(deadline).await?;
    // `SET` takes no bind parameter; both values are constants above.
    let set = format!(
        "SET LOCAL hnsw.iterative_scan = {HNSW_ITERATIVE_SCAN}; \
         SET LOCAL hnsw.ef_search = {HNSW_EF_SEARCH}"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(set))
        .execute(&mut *tx)
        .await
        .map_err(engine)?;
    Ok(tx)
}

/// `hnsw.iterative_scan` and `hnsw.ef_search` inside the vector arm's
/// transaction, then on the same connection after it commits.
///
/// For `tests/search_vector.rs`: it opens the transaction the vector arm
/// opens, so a missing `BEGIN` (where `SET LOCAL` does nothing) or a
/// session-wide `SET` shows in the answer.
#[allow(clippy::type_complexity)]
pub async fn hnsw_settings_probe(
    pool: &PgPool,
) -> Result<
    (
        (Option<String>, Option<String>),
        (Option<String>, Option<String>),
    ),
    Status,
> {
    const READ: &str = "SELECT current_setting('hnsw.iterative_scan', true), \
                        current_setting('hnsw.ef_search', true)";
    let mut held = txn::acquire(pool, Deadline::none()).await?;
    let inside = {
        let mut tx = vector_transaction(&mut held, Deadline::none())
            .await
            .map_err(|_| Status::internal("probe"))?;
        let inside: (Option<String>, Option<String>) = sqlx::query_as(READ)
            .fetch_one(&mut *tx)
            .await
            .map_err(internal)?;
        tx.commit().await.map_err(internal)?;
        inside
    };
    let after: (Option<String>, Option<String>) = sqlx::query_as(READ)
        .fetch_one(held.conn())
        .await
        .map_err(internal)?;
    Ok((inside, after))
}

/// The BM25 arm's statement.
///
/// `left(content, 1024)` is 1,024 CHARACTERS, at most 4,096 bytes: the byte
/// cut is [`snippet`]'s, and a 4 MiB content never leaves the engine whole.
fn lexical(readable: &Readable<'_>, req: &SearchMemoriesRequest, limit: i32) -> Builder {
    let mut query = Builder::new("SELECT id, tags, left(content, ");
    query.push_bind(SNIPPET_BYTES as i32);
    query.push(") AS head, -(fa_norm(content) <@> ");
    bm25(&mut query, &req.query_text);
    query.push(")::float8 AS score FROM memory WHERE ");
    readable.push(&mut query);
    query.push(" AND (fa_norm(content) <@> ");
    bm25(&mut query, &req.query_text);
    query.push(") < 0");
    filters(&mut query, req);
    query.push(" ORDER BY fa_norm(content) <@> ");
    bm25(&mut query, &req.query_text);
    query.push(", id LIMIT ");
    query.push_bind(i64::from(limit));
    query
}

/// The vector arm's statement: the top `limit` by cosine distance under the
/// query's checkpoint, sorted again by distance outside the materialized CTE.
fn nearest(
    readable: &Readable<'_>,
    req: &SearchMemoriesRequest,
    vector: &pgvector::Vector,
    limit: i32,
) -> Builder {
    let mut query = Builder::new("WITH v AS MATERIALIZED (SELECT id, tags, left(content, ");
    query.push_bind(SNIPPET_BYTES as i32);
    query.push(") AS head, embedding <=> ");
    query.push_bind(vector.clone());
    query.push(" AS distance FROM memory WHERE ");
    readable.push(&mut query);
    query.push(" AND embedding_checkpoint_sha256 = ");
    query.push_bind(req.query_embedding_checkpoint_sha256.clone());
    filters(&mut query, req);
    query.push(" ORDER BY embedding <=> ");
    query.push_bind(vector.clone());
    query.push(" LIMIT ");
    query.push_bind(i64::from(limit));
    query.push(") SELECT id, tags, head, distance FROM v ORDER BY distance, id");
    query
}

/// `exclude_ids` and `require_tags`, on either arm.
fn filters(query: &mut Builder, req: &SearchMemoriesRequest) {
    if !req.exclude_ids.is_empty() {
        query.push(" AND id <> ALL(");
        query.push_bind(req.exclude_ids.clone());
        query.push(")");
    }
    // One `?|` per set: the stored tags hold at least one id of EVERY set. An
    // empty set binds an empty array, and `?|` over none is false: it matches
    // nothing, as memory.proto states.
    for set in &req.require_tags {
        query.push(" AND tags ?| ");
        query.push_bind(set.ids.clone());
        query.push("::text[]");
    }
}

/// One candidate hit and the arms that found it.
struct Found {
    id: String,
    tags: Vec<String>,
    head: String,
    /// The rank in the BM25 arm, from 1, and pg_textsearch's score.
    bm25: Option<(usize, f64)>,
    /// The rank in the vector arm, from 1.
    vector: Option<usize>,
}

impl Found {
    fn fused(&self) -> f64 {
        let term = |rank: usize| 1.0 / (f64::from(RRF_K) + rank as f64);
        self.bm25.map_or(0.0, |(rank, _)| term(rank)) + self.vector.map_or(0.0, term)
    }

    fn hit(self) -> MemoryHit {
        let fused = self.fused();
        let (kind, score) = match (self.bm25, self.vector) {
            (Some((_, bm25)), None) => (ScoreKind::Bm25, bm25),
            (None, Some(_)) => (ScoreKind::Cosine, fused),
            _ => (ScoreKind::Hybrid, fused),
        };
        MemoryHit {
            id: self.id,
            snippet: snippet(&self.head).to_string(),
            score,
            tags: self.tags,
            score_kind: kind as i32,
        }
    }
}

/// Reciprocal rank fusion of the two arms' rows, each in its own rank order.
fn fuse(lexical: &[PgRow], nearest: &[PgRow], limit: i32) -> Result<Vec<MemoryHit>, Status> {
    let mut found: Vec<Found> = Vec::with_capacity(lexical.len() + nearest.len());
    let mut at: HashMap<String, usize> = HashMap::new();
    let mut entry = |row: &PgRow| -> Result<usize, Status> {
        let id: String = row.try_get("id").map_err(internal)?;
        if let Some(&i) = at.get(&id) {
            return Ok(i);
        }
        let tags: sqlx::types::Json<Vec<String>> = row.try_get("tags").map_err(internal)?;
        found.push(Found {
            id: id.clone(),
            tags: tags.0,
            head: row.try_get("head").map_err(internal)?,
            bm25: None,
            vector: None,
        });
        at.insert(id, found.len() - 1);
        Ok(found.len() - 1)
    };
    let mut ranks = Vec::with_capacity(lexical.len() + nearest.len());
    for (rank, row) in lexical.iter().enumerate() {
        let score: f64 = row.try_get("score").map_err(internal)?;
        ranks.push((entry(row)?, Some((rank + 1, score)), None));
    }
    for (rank, row) in nearest.iter().enumerate() {
        ranks.push((entry(row)?, None, Some(rank + 1)));
    }
    for (i, bm25, vector) in ranks {
        found[i].bm25 = found[i].bm25.or(bm25);
        found[i].vector = found[i].vector.or(vector);
    }
    found.sort_by(|a, b| {
        b.fused()
            .total_cmp(&a.fused())
            .then_with(|| a.id.cmp(&b.id))
    });
    found.truncate(limit as usize);
    Ok(found.into_iter().map(Found::hit).collect())
}

/// The query vector, or `None` when the vector arm does not run: no vector, or
/// one of another width. A non-finite value, or a vector with no checkpoint,
/// is refused (memory.proto).
fn query_vector(req: &SearchMemoriesRequest) -> Result<Option<pgvector::Vector>, Status> {
    let values = &req.query_embedding;
    if values.is_empty() {
        return Ok(None);
    }
    finite("query_embedding", values)?;
    if req.query_embedding_checkpoint_sha256.is_empty() {
        return Err(Status::invalid_argument(
            "query_embedding_checkpoint_sha256 is empty while query_embedding is set",
        ));
    }
    no_nul(
        "query_embedding_checkpoint_sha256",
        &req.query_embedding_checkpoint_sha256,
    )?;
    if values.len() != VECTOR_WIDTH {
        return Ok(None);
    }
    Ok(Some(pgvector::Vector::from(values.clone())))
}

/// `to_bm25query(fa_norm($n), 'memory_bm25_english')`, the query text bound
/// once per use: PostgreSQL numbers each placeholder as it is bound. The
/// query passes through the index expression's own `fa_norm` (ADR-1895).
fn bm25(query: &mut Builder, text: &str) {
    query.push("to_bm25query(fa_norm(");
    query.push_bind(text.to_string());
    query.push(format!("), '{BM25_INDEX}')"));
}

/// The longest prefix of `content` that is at most [`SNIPPET_BYTES`] bytes and
/// ends on a character boundary, so it is valid UTF-8.
fn snippet(content: &str) -> &str {
    if content.len() <= SNIPPET_BYTES {
        return content;
    }
    let mut end = SNIPPET_BYTES;
    while !content.is_char_boundary(end) {
        end -= 1;
    }
    &content[..end]
}

/// Empty, or over 4,096 bytes, is refused; so is U+0000, which `TEXT` cannot
/// hold.
fn query_text(text: &str) -> Result<(), Status> {
    if text.is_empty() {
        return Err(Status::invalid_argument("query_text is empty"));
    }
    if text.len() > MAX_QUERY_BYTES {
        return Err(Status::invalid_argument(format!(
            "query_text is {} bytes; at most {MAX_QUERY_BYTES} are allowed",
            text.len()
        )));
    }
    no_nul("query_text", text)
}

/// 0 is 20, above 200 is 200, and a negative limit is refused.
fn limit(requested: i32) -> Result<i32, Status> {
    match requested {
        n if n < 0 => Err(Status::invalid_argument(format!(
            "limit is {n}; it must be 0 or more"
        ))),
        0 => Ok(DEFAULT_LIMIT),
        n => Ok(n.min(MAX_LIMIT)),
    }
}

fn exclude_ids(ids: &[String]) -> Result<(), Status> {
    if ids.len() > MAX_EXCLUDE_IDS {
        return Err(Status::invalid_argument(format!(
            "exclude_ids holds {} ids; at most {MAX_EXCLUDE_IDS} are allowed",
            ids.len()
        )));
    }
    ids.iter().try_for_each(|id| no_nul("exclude_ids", id))
}

fn tag_sets(sets: &[TagIdSet]) -> Result<(), Status> {
    if sets.len() > MAX_TAG_SETS {
        return Err(Status::invalid_argument(format!(
            "require_tags holds {} sets; at most {MAX_TAG_SETS} are allowed",
            sets.len()
        )));
    }
    sets.iter()
        .flat_map(|s| &s.ids)
        .try_for_each(|id| no_nul("require_tags", id))
}

#[cfg(test)]
mod tests {
    use super::{limit, snippet};

    #[test]
    fn limits() {
        assert_eq!(limit(0).ok(), Some(20));
        assert_eq!(limit(1).ok(), Some(1));
        assert_eq!(limit(200).ok(), Some(200));
        assert_eq!(limit(1000).ok(), Some(200));
        assert_eq!(limit(-1).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn a_snippet_never_splits_a_character() {
        let s = format!("{}€", "a".repeat(1022));
        assert_eq!(snippet(&s).len(), 1022);
        let exact = "a".repeat(1024);
        assert_eq!(snippet(&exact), exact);
        let four = "😀".repeat(300);
        assert_eq!(snippet(&four).len(), 1024);
    }
}
