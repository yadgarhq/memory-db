//! The page read of `ListGraphOutbox`, length first (yaadgaar #1447): the
//! first read and the byte cut, then the content of the page's rows, in one
//! snapshot. See the parent module's docs.

use prost::encoding::encoded_len_varint;
use prost::Message as _;
use sqlx::types::Json;
use sqlx::{PgPool, Postgres, Row as _, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;

use super::token;
use crate::embedding::LIST_RESPONSE_BUDGET;
use crate::pb::yadgar::common::v1::Meta;
use crate::pb::yadgar::memory::v1::{GraphOutboxRow, ListGraphOutboxResponse};
use crate::rows::timestamp;
use crate::service::MemoryDb;
use crate::sql::{engine, internal, Builder, Failure};
use crate::txn;

impl MemoryDb {
    /// One page in one snapshot: the lengths, the cut, then the content of
    /// the rows the page holds (the module docs' length-first read).
    pub(super) async fn page_once(
        &self,
        after: Option<(&str, i64)>,
        limit: i32,
        deadline: Deadline,
    ) -> Result<ListGraphOutboxResponse, Failure> {
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut tx = held.begin_write(deadline).await?;
        let page = Prefix::read(&mut tx, after, limit).await?;
        let mut rows = page.rows;
        if let Some(mut query) = content_query("", after, &rows) {
            let found = query.build().fetch_all(&mut *tx).await.map_err(engine)?;
            if found.len() != rows.len() {
                tracing::error!("a snapshot read returned another row count");
                return Err(Status::internal("storage error").into());
            }
            for (row, got) in rows.iter_mut().zip(found.iter()) {
                row.content = content(row, got)?;
            }
        }
        tx.commit().await.map_err(engine)?;
        let next_page_token = match rows.last() {
            Some(last) if rows.len() < page.read => token(last),
            _ => String::new(),
        };
        Ok(ListGraphOutboxResponse {
            rows,
            next_page_token,
        })
    }
}

/// How many of `found`, the page query's rows in key order (one more than
/// the page when a next page exists), the page holds (erratum, #1446).
///
/// The longest prefix, at most `limit` rows, whose encoded
/// `ListGraphOutboxResponse` fits `budget`: each row framed as one
/// `repeated GraphOutboxRow rows = 1` element, and the `next_page_token`
/// the page carries when a row of `found` is left out. The first row is
/// held even when it alone passes `budget`, so a drain never stalls on it.
#[cfg(test)]
pub(super) fn fit(found: &[GraphOutboxRow], limit: usize, budget: usize) -> usize {
    let lens: Vec<usize> = found.iter().map(GraphOutboxRow::encoded_len).collect();
    fit_lens(found, &lens, limit, budget)
}

/// `fit` with each row's encoded length given in `lens`, so the rows of
/// `found` may carry no content yet (the length-first read, #1447).
pub(super) fn fit_lens(
    found: &[GraphOutboxRow],
    lens: &[usize],
    limit: usize,
    budget: usize,
) -> usize {
    let framed = |len: usize| 1 + encoded_len_varint(len as u64) + len;
    let mut size = 0;
    let mut held = 0;
    for (row, len) in found.iter().zip(lens).take(limit) {
        size += framed(*len);
        let token_len = if held + 1 < found.len() {
            framed(token(row).len())
        } else {
            0
        };
        if held > 0 && size + token_len > budget {
            break;
        }
        held += 1;
    }
    held
}

/// The encoded length of `row` once it holds `bytes` bytes of content:
/// field 5's tag, its length prefix and the bytes, or nothing for empty
/// content (proto3 writes no empty string).
pub(super) fn row_len(row: &GraphOutboxRow, bytes: usize) -> usize {
    let content = if bytes == 0 {
        0
    } else {
        1 + encoded_len_varint(bytes as u64) + bytes
    };
    row.encoded_len() + content
}

/// The page the first read chose: its rows with no content yet, and how
/// many rows that read returned (one more than the page when a next page
/// exists).
struct Prefix {
    rows: Vec<GraphOutboxRow>,
    read: usize,
}

impl Prefix {
    /// The first read and the cut, inside `tx`, which has not read yet. It
    /// makes `tx` REPEATABLE READ, READ ONLY, so the content read after it
    /// sees the same snapshot.
    async fn read(
        tx: &mut Transaction<'_, Postgres>,
        after: Option<(&str, i64)>,
        limit: i32,
    ) -> Result<Prefix, Failure> {
        // Copied from `embedding::work_once`. Allowed after `begin_write`'s
        // `SET LOCAL`: a SET takes no snapshot.
        sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut **tx)
            .await
            .map_err(engine)?;
        let found = page_query("", after, limit)
            .build()
            .fetch_all(&mut **tx)
            .await
            .map_err(engine)?;
        let (mut rows, lens): (Vec<_>, Vec<_>) = found
            .iter()
            .map(head)
            .collect::<Result<Vec<_>, Status>>()?
            .into_iter()
            .unzip();
        let read = rows.len();
        rows.truncate(fit_lens(&rows, &lens, limit as usize, LIST_RESPONSE_BUDGET));
        Ok(Prefix { rows, read })
    }
}

/// The content the second read returned for `row`, once its key is the
/// one the first read put at that place.
fn content(row: &GraphOutboxRow, got: &sqlx::postgres::PgRow) -> Result<String, Status> {
    let id: String = got.try_get("memory_id").map_err(internal)?;
    let version: i64 = got.try_get("version").map_err(internal)?;
    if id != row.memory_id || u64::try_from(version).ok() != Some(row.version) {
        tracing::error!(%id, expected = %row.memory_id, "a snapshot read lost a row");
        return Err(Status::internal("storage error"));
    }
    let content: Option<String> = got.try_get("content").map_err(internal)?;
    Ok(content.unwrap_or_default())
}

/// One row of the first read: the row with empty content, and its encoded
/// length with the content it stores ([`row_len`]).
fn head(row: &sqlx::postgres::PgRow) -> Result<(GraphOutboxRow, usize), Status> {
    let version: i64 = row.try_get("version").map_err(internal)?;
    let meta: Vec<u8> = row.try_get("meta").map_err(internal)?;
    let tags: Option<Json<Vec<String>>> = row.try_get("tags").map_err(internal)?;
    // NULL on a FORGET row; the column's CHECK holds content to the bound.
    let bytes: Option<i64> = row.try_get("bytes").map_err(internal)?;
    let bytes =
        usize::try_from(bytes.unwrap_or(0)).map_err(|_| Status::internal("storage error"))?;
    let head = GraphOutboxRow {
        memory_id: row.try_get("memory_id").map_err(internal)?,
        // The column's CHECK holds it at 1 or more.
        version: u64::try_from(version).map_err(|_| Status::internal("storage error"))?,
        kind: i32::from(row.try_get::<i16, _>("kind").map_err(internal)?),
        meta: Some(Meta::decode(meta.as_slice()).map_err(|e| {
            tracing::error!(error = %e, "memory-db stored an outbox meta it cannot decode");
            Status::internal("storage error")
        })?),
        content: String::new(),
        tags: tags.map(|t| t.0).unwrap_or_default(),
        created_at: Some(timestamp(row.try_get("created_us").map_err(internal)?)),
    };
    let len = row_len(&head, bytes);
    Ok((head, len))
}

/// The page query, the first read, after `prefix` (`""` to run it,
/// `"EXPLAIN "` to plan it): every column but `content`, and the content's
/// length in bytes. One more row than the page, to learn whether a next
/// page exists.
fn page_query(prefix: &str, after: Option<(&str, i64)>, limit: i32) -> Builder {
    let mut query = Builder::new(format!(
        "{prefix}SELECT memory_id, version, kind, meta, \
         octet_length(content)::BIGINT AS bytes, tags, \
         (EXTRACT(EPOCH FROM created_at) * 1000000)::BIGINT AS created_us \
         FROM memory_graph_outbox"
    ));
    push_after(&mut query, after);
    query.push(" ORDER BY memory_id, version LIMIT ");
    query.push_bind(i64::from(limit) + 1);
    query
}

/// The content query, the second read, for the page `rows` after `after`:
/// the same key range and order as the page query, `LIMIT` the page's row
/// count. In the first read's snapshot those are the page's rows and no
/// other, and the caller checks each key. `None` for an empty page, which
/// reads nothing.
///
/// No upper bound on the key: with one, the planner estimates the whole
/// range against the `LIMIT` and picks a bitmap scan and a sort (measured on
/// 10,000 rows); without one the plan is the page query's, a range read of
/// the primary key with no sort.
fn content_query(
    prefix: &str,
    after: Option<(&str, i64)>,
    rows: &[GraphOutboxRow],
) -> Option<Builder> {
    if rows.is_empty() {
        return None;
    }
    let mut query = Builder::new(format!(
        "{prefix}SELECT memory_id, version, content FROM memory_graph_outbox"
    ));
    push_after(&mut query, after);
    query.push(" ORDER BY memory_id, version LIMIT ");
    query.push_bind(rows.len() as i64);
    Some(query)
}

/// The keyset bound both reads share: rows after the token's key.
fn push_after(query: &mut Builder, after: Option<(&str, i64)>) {
    if let Some((id, version)) = after {
        query.push(" WHERE (memory_id, version) > (");
        query.push_bind(id.to_string());
        query.push(", ");
        query.push_bind(version);
        query.push(")");
    }
}

/// The engine's plan for the page query, as text, one line per plan row.
///
/// For `tests/graph_outbox.rs`, which asserts that a page reads the
/// primary-key range from the token onward and sorts nothing. It plans the
/// same statement the RPC runs.
pub async fn explain(
    pool: &PgPool,
    after: Option<(&str, u64)>,
    page_size: i32,
) -> Result<String, sqlx::Error> {
    plan(pool, "EXPLAIN ", after, page_size).await
}

/// [`explain`] with `EXPLAIN (VERBOSE)`, which names each node's output
/// columns. For `tests/graph_outbox.rs`, which asserts that the first read
/// outputs `content` only inside `octet_length` (#1447).
pub async fn explain_columns(
    pool: &PgPool,
    after: Option<(&str, u64)>,
    page_size: i32,
) -> Result<String, sqlx::Error> {
    plan(pool, "EXPLAIN (VERBOSE) ", after, page_size).await
}

async fn plan(
    pool: &PgPool,
    prefix: &str,
    after: Option<(&str, u64)>,
    page_size: i32,
) -> Result<String, sqlx::Error> {
    let after = after.map(|(id, v)| (id, i64::try_from(v).unwrap_or(i64::MAX)));
    let rows = page_query(prefix, after, page_size)
        .build()
        .fetch_all(pool)
        .await?;
    let lines = rows
        .iter()
        .map(|row| row.try_get::<String, _>(0))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(lines.join("\n"))
}

/// The engine's plan for the content query, run with `EXPLAIN (ANALYZE)`,
/// as text, one line per plan row; `""` for an empty page.
///
/// For `tests/graph_outbox.rs`, which asserts that the second read returns
/// the page's rows and no row after them, and reads the primary-key range
/// with no sort. It runs the RPC's own first read and cut in one snapshot,
/// then plans the same content statement the RPC runs. ANALYZE executes the
/// statement and discards its rows, so it detoasts no content.
pub async fn explain_content(
    pool: &PgPool,
    after: Option<(&str, u64)>,
    page_size: i32,
) -> Result<String, Status> {
    let after = after.map(|(id, v)| (id, i64::try_from(v).unwrap_or(i64::MAX)));
    let mut tx = pool.begin().await.map_err(internal)?;
    let page = Prefix::read(&mut tx, after, page_size)
        .await
        .map_err(|failure| match failure {
            Failure::Status(status) => status,
            Failure::Contended(_) => Status::internal("contended"),
        })?;
    let Some(mut query) = content_query(
        "EXPLAIN (ANALYZE, TIMING OFF, SUMMARY OFF) ",
        after,
        &page.rows,
    ) else {
        return Ok(String::new());
    };
    let rows = query.build().fetch_all(&mut *tx).await.map_err(internal)?;
    let lines = rows
        .iter()
        .map(|row| row.try_get::<String, _>(0))
        .collect::<Result<Vec<_>, _>>()
        .map_err(internal)?;
    Ok(lines.join("\n"))
}
