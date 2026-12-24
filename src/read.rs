//! `GetMemory`, `BatchGetMemories` and `ListMemories`.
//!
//! Every read builds its statement on [`Readable::push`], so every read gets
//! the same predicate: the project axis, the D12 ladder with the PROJECT arm,
//! ADR-0522's arm, and the expiry and tombstone filter. A read whose
//! `owner_reads_own_record` states nothing is refused before a connection is
//! taken.
//!
//! [`Readable::push`]: crate::sql::Readable::push

use std::collections::HashMap;

use prost::Message as _;
use sqlx::Row as _;
use tonic::Status;
use yadgar_dial::Deadline;

use crate::pb::yadgar::memory::v1::*;
use crate::rows::{self, COLUMNS, SUMMARY_COLUMNS};
use crate::service::MemoryDb;
use crate::sql::{internal, no_nul, scope_of, Builder, Reach};
use crate::txn;

/// D56 bounds reads. The same numbers as task-db, and the proto states them.
const MAX_PAGE: i32 = 500; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const DEFAULT_PAGE: i32 = 50; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
/// D56's sanity cap: one list page fits one batch.
const MAX_BATCH: usize = 500; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
/// tonic's default DECODING limit, which the receiving client (`memory`)
/// keeps. tonic's server-side encoding limit is unbounded by default, so
/// memory-db measures the response itself (D56).
const MAX_RESPONSE_BYTES: usize = 4_194_304; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.

impl MemoryDb {
    pub(crate) async fn get(
        &self,
        req: GetMemoryRequest,
        deadline: Deadline,
    ) -> Result<GetMemoryResponse, Status> {
        let scope = scope_of(&req.scope)?;
        no_nul("id", &req.id)?;
        let reach = Reach::read(scope, self.project_arm)?;
        let readable = reach.readable()?;

        let mut query = Builder::new(format!("SELECT {COLUMNS} FROM memory WHERE id = "));
        query.push_bind(req.id.clone());
        query.push(" AND ");
        readable.push(&mut query);

        let mut held = txn::acquire(&self.pool, deadline).await?;
        let row = query
            .build()
            .fetch_optional(held.conn())
            .await
            .map_err(internal)?
            .ok_or_else(|| Status::not_found("no such memory in this scope"))?;
        Ok(GetMemoryResponse {
            memory: Some(rows::memory(&row)?),
        })
    }

    pub(crate) async fn batch_get(
        &self,
        req: BatchGetMemoriesRequest,
        deadline: Deadline,
    ) -> Result<BatchGetMemoriesResponse, Status> {
        let scope = scope_of(&req.scope)?;
        if req.ids.len() > MAX_BATCH {
            return Err(Status::invalid_argument(format!(
                "ids holds {} ids; at most {MAX_BATCH} are allowed",
                req.ids.len()
            )));
        }
        for id in &req.ids {
            no_nul("ids", id)?;
        }
        let reach = Reach::read(scope, self.project_arm)?;
        let readable = reach.readable()?;
        if req.ids.is_empty() {
            return Ok(BatchGetMemoriesResponse::default());
        }

        let mut query = Builder::new(format!("SELECT {COLUMNS} FROM memory WHERE id = ANY("));
        query.push_bind(req.ids.clone());
        query.push(") AND ");
        readable.push(&mut query);

        let mut held = txn::acquire(&self.pool, deadline).await?;
        let found = query
            .build()
            .fetch_all(held.conn())
            .await
            .map_err(internal)?;
        drop(held);

        let mut by_id = HashMap::with_capacity(found.len());
        for row in &found {
            let id: String = row.try_get("id").map_err(internal)?;
            by_id.insert(id, row);
        }
        let found = by_id.len();
        bounded(&req.ids, by_id, found)
    }

    pub(crate) async fn list(
        &self,
        req: ListMemoriesRequest,
        deadline: Deadline,
    ) -> Result<ListMemoriesResponse, Status> {
        let scope = scope_of(&req.scope)?;
        let limit = page_size(req.page_size)?;
        no_nul("page_token", &req.page_token)?;
        let reach = Reach::read(scope, self.project_arm)?;
        let readable = reach.readable()?;

        let mut query = Builder::new(format!("SELECT {SUMMARY_COLUMNS} FROM memory WHERE "));
        readable.push(&mut query);
        if !req.page_token.is_empty() {
            // Keyset, not OFFSET: the id is a UUIDv7 URN, so a page boundary
            // is a value, and a row is never skipped or repeated when the set
            // changes between pages. `id` is `COLLATE "C"`, so the order is
            // byte order whatever the cluster's locale.
            query.push(" AND id > ");
            query.push_bind(req.page_token.clone());
        }
        // One more than asked for, to learn whether a next page exists.
        query.push(" ORDER BY id LIMIT ");
        query.push_bind(i64::from(limit) + 1);

        let mut held = txn::acquire(&self.pool, deadline).await?;
        let mut found = query
            .build()
            .fetch_all(held.conn())
            .await
            .map_err(internal)?;
        let more = found.len() > limit as usize;
        found.truncate(limit as usize);
        let memories = found
            .iter()
            .map(rows::summary)
            .collect::<Result<Vec<_>, _>>()?;
        let next_page_token = match memories.last() {
            Some(last) if more => last.id.clone(),
            _ => String::new(),
        };
        Ok(ListMemoriesResponse {
            memories,
            next_page_token,
        })
    }
}

/// The response in REQUEST order, each found id once, refused whole when it
/// would pass [`MAX_RESPONSE_BYTES`]. The message names how many records fit,
/// in request order, of the `found` that matched (D56).
fn bounded(
    ids: &[String],
    mut by_id: HashMap<String, &sqlx::postgres::PgRow>,
    found: usize,
) -> Result<BatchGetMemoriesResponse, Status> {
    let mut memories = Vec::with_capacity(found);
    let mut size = 0usize;
    for id in ids {
        let Some(row) = by_id.remove(id) else {
            continue;
        };
        let memory = rows::memory(row)?;
        // One `repeated Memory memories = 1` element: a one-byte tag, the
        // length as a varint, and the message.
        let len = memory.encoded_len();
        size += 1 + prost::encoding::encoded_len_varint(len as u64) + len;
        if size > MAX_RESPONSE_BYTES {
            return Err(Status::resource_exhausted(format!(
                "the response would pass {MAX_RESPONSE_BYTES} bytes: {} of {found} records fit; \
                 ask for fewer ids",
                memories.len()
            )));
        }
        memories.push(memory);
    }
    Ok(BatchGetMemoriesResponse { memories })
}

/// 0 is the default page, above 500 is 500, and a negative size is refused
/// (proto v5.0.0) before anything is read.
fn page_size(requested: i32) -> Result<i32, Status> {
    match requested {
        n if n < 0 => Err(Status::invalid_argument(format!(
            "page_size is {n}; it must be 0 or more"
        ))),
        0 => Ok(DEFAULT_PAGE),
        n if n > MAX_PAGE => Ok(MAX_PAGE),
        n => Ok(n),
    }
}

#[cfg(test)]
mod tests {
    use super::page_size;

    #[test]
    fn page_sizes() {
        assert_eq!(page_size(0).ok(), Some(50));
        assert_eq!(page_size(1).ok(), Some(1));
        assert_eq!(page_size(500).ok(), Some(500));
        assert_eq!(page_size(501).ok(), Some(500));
        assert_eq!(
            page_size(-1).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}
