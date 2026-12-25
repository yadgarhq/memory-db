//! `SearchMemories`: the BM25 arm (M11, ADR-1638, ADR-1825).
//!
//! One statement, on [`Readable::push`] like every other read, so a search
//! reaches exactly what `GetMemory` reaches: the project axis, the D12 ladder
//! with the PROJECT arm (MO17), ADR-0522's arm, and the expiry and tombstone
//! filter. A row out of reach is never scored and then dropped; it is never
//! fetched.
//!
//! **THE SHAPE IS ADR-1825's.**
//!
//! ```sql
//! WHERE <read predicate> AND (content <@> q) < 0
//! ORDER BY content <@> q, id LIMIT k
//! ```
//!
//! - pg_textsearch's `<@>` is negative for a match and lower for a better one.
//!   The guard `< 0` keeps a non-matching row (score 0) out whatever plan the
//!   planner picks: the BM25 index scan returns matches only, but a plan
//!   without it scores every visible row.
//! - `MemoryHit.score` is `-(content <@> q)`, so it is above 0 and higher is
//!   better, as memory.proto states.
//! - `id` breaks ties, ascending (memory.proto). The planner keeps the index
//!   order and adds an Incremental Sort on `id` within equal scores.
//! - pg_textsearch's settings stay at their defaults, and nothing over-fetches.
//! - A read: nothing is written, heat included (no bump on read).
//!
//! [`Readable::push`]: crate::sql::Readable::push

use sqlx::Row as _;
use tonic::Status;
use yadgar_dial::Deadline;

use crate::pb::yadgar::memory::v1::*;
use crate::pb::yadgar::tag::v1::TagIdSet;
use crate::service::MemoryDb;
use crate::sql::{fetch_all, internal, no_nul, scope_of, Builder, Reach};

/// Migration 3's index: `to_bm25query` names the index it scores against.
pub const BM25_INDEX: &str = "memory_bm25_english";

/// The bounds memory.proto states on `SearchMemoriesRequest`.
const MAX_QUERY_BYTES: usize = 4096; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const DEFAULT_LIMIT: i32 = 20; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const MAX_LIMIT: i32 = 200; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const MAX_EXCLUDE_IDS: usize = 500; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const MAX_TAG_SETS: usize = 32; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
/// `MemoryHit.snippet`: the longest UTF-8 prefix of `content` of at most this
/// many BYTES.
const SNIPPET_BYTES: usize = 1024; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.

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
        let reach = Reach::read(scope, self.project_arm)?;
        let readable = reach.readable()?;

        // `left(content, 1024)` is 1,024 CHARACTERS, at most 4,096 bytes: the
        // byte cut is [`snippet`]'s, and a 4 MiB content never leaves the
        // engine whole.
        let make = || {
            let mut query = Builder::new("SELECT id, tags, left(content, ");
            query.push_bind(SNIPPET_BYTES as i32);
            query.push(") AS head, -(content <@> ");
            bm25(&mut query, &req.query_text);
            query.push(")::float8 AS score FROM memory WHERE ");
            readable.push(&mut query);
            query.push(" AND (content <@> ");
            bm25(&mut query, &req.query_text);
            query.push(") < 0");
            if !req.exclude_ids.is_empty() {
                query.push(" AND id <> ALL(");
                query.push_bind(req.exclude_ids.clone());
                query.push(")");
            }
            // One `?|` per set: the stored tags hold at least one id of EVERY set.
            // An empty set binds an empty array, and `?|` over none is false: it
            // matches nothing, as memory.proto states.
            for set in &req.require_tags {
                query.push(" AND tags ?| ");
                query.push_bind(set.ids.clone());
                query.push("::text[]");
            }
            query.push(" ORDER BY content <@> ");
            bm25(&mut query, &req.query_text);
            query.push(", id LIMIT ");
            query.push_bind(i64::from(limit));
            query
        };
        let found = fetch_all(&self.pool, deadline, make).await?;
        let hits = found.iter().map(hit).collect::<Result<Vec<_>, _>>()?;
        Ok(SearchMemoriesResponse { hits })
    }
}

/// `to_bm25query($n, 'memory_bm25_english')`, the query text bound once per
/// use: PostgreSQL numbers each placeholder as it is bound.
fn bm25(query: &mut Builder, text: &str) {
    query.push("to_bm25query(");
    query.push_bind(text.to_string());
    query.push(format!(", '{BM25_INDEX}')"));
}

fn hit(row: &sqlx::postgres::PgRow) -> Result<MemoryHit, Status> {
    let tags: sqlx::types::Json<Vec<String>> = row.try_get("tags").map_err(internal)?;
    let head: String = row.try_get("head").map_err(internal)?;
    Ok(MemoryHit {
        id: row.try_get("id").map_err(internal)?,
        snippet: snippet(&head).to_string(),
        score: row.try_get("score").map_err(internal)?,
        tags: tags.0,
    })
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
