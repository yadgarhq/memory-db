//! `ListHeatTargets` (plan M26, MO15 (a), MO19, ADR-1842): the id, owner and
//! project of every live row, keyset-paged on id, for the heat module's decay
//! pass.
//!
//! **EVERY OWNER, EVERY PROJECT.** The request's `Scope` is telemetry only
//! (MO16): no field of it is reach, and it is not checked with `scope_of`,
//! which would refuse a `Scope` that names no user. memory-db admits the verb
//! from `memory`'s client certificate name alone ([`crate::caller`]), and that
//! gate is the only thing that stands between a caller and every owner's ids.
//!
//! **LIVE ROWS ONLY** ([`LIVE`], ADR-1637): a soft-deleted row and a row whose
//! `valid_until` has passed are not returned. PRIVATE rows are returned: the
//! verb returns ids and owners, never content.
//!
//! **NO SEEDED FILTER YET.** memory-db stores no origin, so every live row is
//! returned. Seeds SD-M2 adds the filter to this file, in the same change as
//! its `AdjustHeat` refusal (MO19).
//!
//! **EACH `HeatTarget.scope` HOLDS THE OWNER AND THE PROJECT, AND NOTHING
//! ELSE.** That is what `AdjustHeat`'s reach reads (owner + project + LIVE,
//! ADR-1834), so `AdjustHeat` with that `Scope` reaches the row. A row with no
//! project stores `project_id` as the empty string, and the `Scope` carries it
//! the same way.
//!
//! **KEYSET ON THE PRIMARY KEY.** The page token is the last id of the page.
//! `id` is `COLLATE "C"`, so the order is byte order, and the page query is a
//! range read of `memory_pkey` from the token onward with no sort. A row is
//! never skipped or repeated when the set changes between pages.
//!
//! **A READ.** It writes nothing: no heat, no version, no claim.

use sqlx::{PgPool, Row as _};
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::caller::admit;
use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::memory::v1::{HeatTarget, ListHeatTargetsRequest, ListHeatTargetsResponse};
use crate::service::{envelope, MemoryDb, SERVICE};
use crate::sql::{fetch_all, internal, tel_scope, Builder, LIVE};

/// The RPC name, on the call record and in the gate's refusal.
const RPC: &str = "ListHeatTargets";
/// MO19: a page is 0 to 1,000 ids, so every value of heat's `batch.size`
/// (1 to 1,000) has its effect.
const MAX_PAGE: i32 = 1_000; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
const DEFAULT_PAGE: i32 = 500; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.
/// Every id memory-db issues is this prefix and a hyphenated UUIDv7.
const ID_PREFIX: &str = "yadgar:memory:";

impl MemoryDb {
    /// `ListHeatTargets` as `caller`: the gate, then the page bounds and the
    /// token, then one read.
    ///
    /// `Call::start` is the first statement, so no path through it, the
    /// refusal included, avoids its telemetry record (`observe-coverage`).
    ///
    /// Public so `tests/heat_targets.rs` can drive the gate with a chosen
    /// name. The trait method is the only path a network caller has, and it
    /// always passes the name the handshake verified.
    pub async fn list_heat_targets_as(
        &self,
        caller: Option<&str>,
        request: Request<ListHeatTargetsRequest>,
    ) -> Result<Response<ListHeatTargetsResponse>, Status> {
        let call = Call::start(
            SERVICE,
            RPC,
            Kind::Read,
            tel_scope(&request.get_ref().scope),
        );
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        call.run(
            async move {
                admit(RPC, caller)?;
                self.heat_targets(req, deadline).await
            },
            |r| envelope(r, r.targets.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn heat_targets(
        &self,
        req: ListHeatTargetsRequest,
        deadline: Deadline,
    ) -> Result<ListHeatTargetsResponse, Status> {
        let limit = page_size(req.page_size)?;
        let after = after(&req.page_token)?;

        let found = fetch_all(&self.pool, deadline, || {
            page_query("", after.as_deref(), limit)
        })
        .await?;
        let more = found.len() > limit as usize;
        let targets = found
            .iter()
            .take(limit as usize)
            .map(|row| {
                Ok(HeatTarget {
                    id: row.try_get("id").map_err(internal)?,
                    scope: Some(Scope {
                        user_id: row.try_get("owner_user_id").map_err(internal)?,
                        project_id: row.try_get("project_id").map_err(internal)?,
                        ..Default::default()
                    }),
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        let next_page_token = match targets.last() {
            Some(last) if more => last.id.clone(),
            _ => String::new(),
        };
        Ok(ListHeatTargetsResponse {
            targets,
            next_page_token,
        })
    }
}

/// The page query, after `prefix` (`""` to run it, `"EXPLAIN "` to plan it).
/// One more row than the page, to learn whether a next page exists.
fn page_query(prefix: &str, after: Option<&str>, limit: i32) -> Builder {
    let mut query = Builder::new(format!(
        "{prefix}SELECT id, owner_user_id, project_id FROM memory WHERE {LIVE}"
    ));
    if let Some(after) = after {
        query.push(" AND id > ");
        query.push_bind(after.to_string());
    }
    query.push(" ORDER BY id LIMIT ");
    query.push_bind(i64::from(limit) + 1);
    query
}

/// The engine's plan for the page query, as text, one line per plan row.
///
/// For `tests/heat_targets.rs`, which asserts that a page reads the
/// primary-key range from the token onward and sorts nothing. It plans the
/// same statement the RPC runs.
pub async fn explain(
    pool: &PgPool,
    after: Option<&str>,
    page_size: i32,
) -> Result<String, sqlx::Error> {
    let rows = page_query("EXPLAIN ", after, page_size)
        .build()
        .fetch_all(pool)
        .await?;
    let lines = rows
        .iter()
        .map(|row| row.try_get::<String, _>(0))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(lines.join("\n"))
}

/// 0 gives 500, above 1,000 gives 1,000, and a negative size is refused
/// before anything is read (MO19, `ListHeatTargetsRequest`).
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

/// The id a page starts after, or `None` for the first page.
///
/// A token memory-db issued is a memory id: [`ID_PREFIX`] and a lowercase,
/// hyphenated UUID. Anything else is unreadable and answers
/// `INVALID_ARGUMENT` before anything is read. The token carries no
/// signature: a well-formed id that no page returned is a valid start, and
/// it reveals nothing, because the gate admits `memory` alone.
fn after(token: &str) -> Result<Option<String>, Status> {
    if token.is_empty() {
        return Ok(None);
    }
    let readable = token.strip_prefix(ID_PREFIX).is_some_and(|uuid| {
        uuid::Uuid::parse_str(uuid).is_ok_and(|parsed| parsed.hyphenated().to_string() == uuid)
    });
    if !readable {
        return Err(Status::invalid_argument(
            "page_token is not a token memory-db issued; send the next_page_token of the \
             previous page, or an empty token for the first page",
        ));
    }
    Ok(Some(token.to_string()))
}

#[cfg(test)]
mod tests {
    use super::{after, page_size};
    use tonic::Code;

    #[test]
    fn page_sizes() {
        assert_eq!(page_size(0).ok(), Some(500));
        assert_eq!(page_size(1).ok(), Some(1));
        assert_eq!(page_size(1_000).ok(), Some(1_000));
        assert_eq!(page_size(1_001).ok(), Some(1_000));
        assert_eq!(page_size(-1).unwrap_err().code(), Code::InvalidArgument);
    }

    #[test]
    fn tokens() {
        assert_eq!(after("").ok(), Some(None));
        let id = "yadgar:memory:0192f3c1-8a4e-7c2d-9b11-00000000000a";
        assert_eq!(after(id).ok(), Some(Some(id.to_string())));
        for bad in [
            "x",
            "yadgar:memory:",
            "yadgar:memory:0192F3C1-8A4E-7C2D-9B11-00000000000A",
            "yadgar:memory:0192f3c18a4e7c2d9b1100000000000a",
            "yadgar:memory:{0192f3c1-8a4e-7c2d-9b11-00000000000a}",
            "yadgar:task:0192f3c1-8a4e-7c2d-9b11-00000000000a",
        ] {
            assert_eq!(
                after(bad).unwrap_err().code(),
                Code::InvalidArgument,
                "{bad}"
            );
        }
    }
}
