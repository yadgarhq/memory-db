//! Every refusal `CreateMemory` makes, before a connection is taken.
//!
//! **NOTHING HERE TOUCHES THE ENGINE.** A refusal that reached a statement
//! would answer whatever the engine said — a CHECK or a NUL byte surfaces as
//! `INTERNAL` — and would hold a pooled connection to say it. Each refusal is
//! `INVALID_ARGUMENT` naming the field (ADR-1621, `memory.proto`).

use tonic::Status;

use crate::pb::yadgar::common::v1::{Idempotency, Meta, Scope, ScopeProjectClass, Visibility};
use crate::pb::yadgar::memory::v1::Memory;
use crate::sql::{no_nul, MAX_TEAM_ID};

/// The longest idempotency key, in characters (plan, Schema 2).
const MAX_KEY_CHARS: usize = 255; // ADR-0569-EXCEPTION(CB): the claim column's width, a contract bound.
/// `anchor_reason` in BYTES (ADR-1637); the column's CHECK is the backstop.
const MAX_ANCHOR_REASON_BYTES: usize = 1024; // ADR-0569-EXCEPTION(CB): contract bound in memory.proto.

/// The earliest and latest instant a `TIMESTAMPTZ` column holds that this
/// service accepts: 0001-01-01 and 9999-12-31, so the engine never refuses a
/// `valid_until` with an out-of-range error.
const MIN_SECONDS: i64 = -62_135_596_800;
const MAX_SECONDS: i64 = 253_402_300_799;

/// What the insert writes, decided before the transaction.
pub struct Insert {
    pub visibility: Visibility,
    pub team_id: String,
    /// `Meta.derived_from` as sent (D26), stored in order.
    pub derived_from: Vec<String>,
    /// `valid_until` as (whole seconds, microseconds within the second).
    pub valid_until: Option<(i64, i64)>,
}

/// The caller's key, checked: at most 255 characters, no NUL. Empty is
/// allowed and records no claim.
pub fn key(idempotency: Option<&Idempotency>) -> Result<&str, Status> {
    let key = idempotency.map(|i| i.key.as_str()).unwrap_or("");
    if key.chars().count() > MAX_KEY_CHARS {
        return Err(Status::invalid_argument(format!(
            "idempotency.key is {} characters; at most {MAX_KEY_CHARS} are allowed",
            key.chars().count()
        )));
    }
    no_nul("idempotency.key", key)?;
    Ok(key)
}

/// Check a create and resolve what it stores.
pub fn create(scope: &Scope, memory: &Memory) -> Result<Insert, Status> {
    let meta = memory.meta.clone().unwrap_or_default();
    assigned_by_memory_db(&meta)?;
    if memory.heat != 0.0 {
        return Err(Status::invalid_argument(
            "memory.heat must be 0 on CreateMemory; memory-db stores 1.0",
        ));
    }
    if memory.stability != 0.0 {
        return Err(Status::invalid_argument(
            "memory.stability must be 0 on CreateMemory; memory-db stores 0.0",
        ));
    }
    text(scope, memory, &meta)?;
    let visibility = visibility(scope, meta.visibility)?;
    team_rule(scope, visibility, &meta.team_id)?;
    Ok(Insert {
        visibility,
        team_id: meta.team_id,
        derived_from: meta.derived_from,
        valid_until: memory.valid_until.as_ref().map(valid_until).transpose()?,
    })
}

/// The `Meta` fields memory-db assigns. `derived_from` is NOT one: it is
/// lineage the caller names and memory-db stores (D26, yaadgaar #1143). `id`, `version` and the two
/// timestamps are IGNORED on input, as `CreateMemoryRequest.memory` says;
/// every other assigned field is refused when non-empty (MQ6 (a)).
fn assigned_by_memory_db(meta: &Meta) -> Result<(), Status> {
    let refused = |field: &str| {
        Err(Status::invalid_argument(format!(
            "memory.meta.{field} is assigned by memory-db and must be empty on CreateMemory"
        )))
    };
    if !meta.project_id.is_empty() {
        return refused("project_id");
    }
    if !meta.owner_user_id.is_empty() {
        return refused("owner_user_id");
    }
    if !meta.created_by.is_empty() {
        return refused("created_by");
    }
    if !meta.updated_by.is_empty() {
        return refused("updated_by");
    }
    if meta.deleted_at.is_some() {
        return refused("deleted_at");
    }
    Ok(())
}

/// No NUL anywhere, and every bounded column's width, so the engine refuses
/// nothing a caller sent.
fn text(scope: &Scope, memory: &Memory, meta: &Meta) -> Result<(), Status> {
    no_nul("memory.content", &memory.content)?;
    for tag in &memory.tags {
        no_nul("memory.tags", tag)?;
    }
    no_nul("memory.meta.team_id", &meta.team_id)?;
    for urn in &meta.derived_from {
        no_nul("memory.meta.derived_from", urn)?;
    }
    bounded("memory.source_path", memory.source_path.as_deref(), 1024)?;
    bounded(
        "memory.provenance_agent",
        memory.provenance_agent.as_deref(),
        64,
    )?;
    anchor_reason(memory.anchor_reason.as_deref())?;
    // The scope bound, which the column matches since migration 13 (yaadgaar
    // #1523): a TEAM memory's team is one of `scope.team_ids`.
    width("memory.meta.team_id", &meta.team_id, MAX_TEAM_ID)?;
    scope_widths(scope)
}

/// The scope strings every write stores or claims under, against their
/// columns' widths. Shared with `UpdateMemory` and `DeleteMemory`, which run
/// it before the claim: an oversize value would otherwise reach the claim
/// table and answer `INTERNAL`.
pub fn scope_widths(scope: &Scope) -> Result<(), Status> {
    width("scope.user_id", &scope.user_id, 64)?;
    width("scope.project_id", &scope.project_id, 255)
}

/// An optional `VARCHAR(max)` value: no NUL, and at most `max` characters.
/// Shared with `UpdateMemory`'s masked values.
pub fn bounded(field: &str, value: Option<&str>, max: usize) -> Result<(), Status> {
    if let Some(value) = value {
        no_nul(field, value)?;
        width(field, value, max)?;
    }
    Ok(())
}

/// `anchor_reason`: no NUL, and at most 1,024 BYTES (ADR-1637).
pub fn anchor_reason(reason: Option<&str>) -> Result<(), Status> {
    if let Some(reason) = reason {
        no_nul("memory.anchor_reason", reason)?;
        if reason.len() > MAX_ANCHOR_REASON_BYTES {
            return Err(Status::invalid_argument(format!(
                "memory.anchor_reason is {} bytes; at most {MAX_ANCHOR_REASON_BYTES} are allowed",
                reason.len()
            )));
        }
    }
    Ok(())
}

/// A `VARCHAR(n)` column's width, in characters as PostgreSQL counts them.
fn width(field: &str, value: &str, max: usize) -> Result<(), Status> {
    let n = value.chars().count();
    if n > max {
        return Err(Status::invalid_argument(format!(
            "{field} is {n} characters; at most {max} are allowed"
        )));
    }
    Ok(())
}

/// The visibility to store.
///
/// **UNSET IS NEVER STORED** (`VISIBILITY_UNSPECIFIED` is never persisted).
/// It resolves by the project's class alone (ADR-1818, ADR-1672): PROJECT in
/// an org project, PRIVATE in every other case — an owned project, no
/// project, `SCOPE_PROJECT_CLASS_UNSPECIFIED`, or a class number this build
/// does not know. Nothing reads `project_id` to decide it (ADR-1781).
///
/// An explicit number outside the enum is refused rather than stored: a
/// reader would treat it as PRIVATE, which is not what the caller asked for.
pub fn visibility(scope: &Scope, requested: i32) -> Result<Visibility, Status> {
    match Visibility::try_from(requested) {
        Ok(Visibility::Unspecified) => Ok(default_visibility(scope)),
        // PROJECT needs a project, as the default does: with no
        // `project_id` there are no members for it to be visible to.
        Ok(Visibility::Project) if scope.project_id.is_empty() => Err(Status::invalid_argument(
            "memory.meta.visibility PROJECT needs a scope.project_id; there is no project",
        )),
        Ok(chosen) => Ok(chosen),
        Err(_) => Err(Status::invalid_argument(format!(
            "memory.meta.visibility {requested} is not a Visibility"
        ))),
    }
}

/// ADR-1818's default. An org class with no project is still PRIVATE: the
/// class describes `project_id`, and there is none.
pub fn default_visibility(scope: &Scope) -> Visibility {
    let org = ScopeProjectClass::try_from(scope.project_class) == Ok(ScopeProjectClass::Org);
    if org && !scope.project_id.is_empty() {
        Visibility::Project
    } else {
        Visibility::Private
    }
}

/// TEAM needs a team the caller is in; every other visibility needs none.
fn team_rule(scope: &Scope, visibility: Visibility, team_id: &str) -> Result<(), Status> {
    match visibility {
        Visibility::Team if team_id.is_empty() => Err(Status::invalid_argument(
            "memory.meta.team_id is required when memory.meta.visibility is TEAM",
        )),
        Visibility::Team if !scope.team_ids.iter().any(|t| t == team_id) => {
            Err(Status::invalid_argument(format!(
                "memory.meta.team_id {team_id} is not one of the caller's teams"
            )))
        }
        Visibility::Team => Ok(()),
        _ if !team_id.is_empty() => Err(Status::invalid_argument(format!(
            "memory.meta.team_id must be empty unless memory.meta.visibility is TEAM; \
             it is {team_id} with visibility {}",
            visibility.as_str_name()
        ))),
        _ => Ok(()),
    }
}

/// A `google.protobuf.Timestamp` as (seconds, microseconds), refused when it
/// is malformed or outside what the column holds. Sub-microsecond precision
/// is dropped, as PostgreSQL would.
pub fn valid_until(t: &prost_types::Timestamp) -> Result<(i64, i64), Status> {
    if !(0..1_000_000_000).contains(&t.nanos) || !(MIN_SECONDS..=MAX_SECONDS).contains(&t.seconds) {
        return Err(Status::invalid_argument(
            "memory.valid_until is not a timestamp between 0001-01-01 and 9999-12-31",
        ));
    }
    Ok((t.seconds, i64::from(t.nanos / 1_000)))
}

#[cfg(test)]
mod tests;
