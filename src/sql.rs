//! How a caller's reach becomes a `WHERE` clause, and how an engine error
//! becomes a status. Ported from task-db's `src/sql.rs` to PostgreSQL.
//!
//! Everything here exists because scope is enforced in the STATEMENT rather than
//! after it. A row the caller may not see must never be fetched and then
//! filtered — the difference matters the day someone logs the pre-filter result,
//! and it is the difference between a leak and a bug.
//!
//! **ONE BUILDER, NOT HOLES AND BINDERS.** task-db renders `?` holes in one
//! method and binds them in another, and documents at length why the two lists
//! cannot drift. PostgreSQL numbers its placeholders, so a fragment rendered in
//! one order and bound in another names the wrong value silently. Every
//! fragment here is pushed onto one [`sqlx::QueryBuilder`], which numbers each
//! placeholder at the moment its value is bound.
//!
//! **WHAT memory-db ADDS TO task-db's PREDICATE**, each composed beside the
//! D12 ladder and ADR-0522's arm, never into them:
//!
//! - the PROJECT arm (ADR-1672), on only when the chart states the gateway
//!   enforces project membership and org grants (MO17); and
//! - the expiry arm (ADR-1637), a top-level `AND`, so no visibility arm can
//!   reach an expired or deleted row.

use sqlx::{Postgres, QueryBuilder};
use tonic::Status;

use crate::pb::yadgar::common::v1::{InheritedSetting, Scope, Visibility};
use crate::project_arm::ProjectArm;
use crate::setting::{owner_reach, OwnerReach};

/// How an engine error becomes a status, in its own file.
mod status;
pub use status::{contention, internal};

/// ADR-1616's retry, for the read path and the write path.
mod retry;
pub(crate) use retry::{engine, fetch_all, fetch_optional, retrying, Failure};

/// The statement builder every read composes its predicate on.
pub type Builder = QueryBuilder<Postgres>;

/// The rows no read may return, whoever asks: soft-deleted (D26) and expired
/// (ADR-1637, MQ8 (b)). Compared with the engine's clock at read time; a row
/// with no `valid_until` never expires.
pub const LIVE: &str = "deleted_at IS NULL AND (valid_until IS NULL OR valid_until > now())";

/// The gateway attests scope from credentials; it is never supplied by the
/// caller (D12). An absent scope is a programming error upstream, not a
/// permissive default — so it is refused rather than treated as "everything".
///
/// The read set and every scope string are checked here too, because every
/// RPC calls this before it touches the pool.
pub fn scope_of(scope: &Option<Scope>) -> Result<&Scope, Status> {
    let scope = scope.as_ref().ok_or_else(|| {
        Status::invalid_argument("scope is required and is attested by the gateway")
    })?;
    no_nul("scope.user_id", &scope.user_id)?;
    no_nul("scope.project_id", &scope.project_id)?;
    for team in &scope.team_ids {
        no_nul("scope.team_ids", team)?;
    }
    for project in &scope.project_ids {
        no_nul("scope.project_ids", project)?;
    }
    scope_bounds(scope)?;
    read_set_of(scope)?;
    Ok(scope)
}

/// Entries in `Scope.team_ids` (yaadgaar 1312).
pub const MAX_TEAM_IDS: usize = 256; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// One `Scope.team_ids` entry, in code points. A legal team id is
/// "yadgar:team:" plus a 63-character name (75), and iam-db's `iam_team.id` is
/// VARCHAR(96). NEVER 64: it would lock out members of legal teams.
pub const MAX_TEAM_ID: usize = 96; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// `Scope.request_id`, in code points.
pub const MAX_REQUEST_ID: usize = 128; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// `Scope.instance_id`, in code points.
pub const MAX_INSTANCE_ID: usize = 128; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.

/// `Scope.user_id`, in code points: the `owner_user_id` and claim `user_id`
/// columns it binds to are 64 wide.
pub const MAX_USER_ID: usize = 64; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// `Scope.project_id` and each `Scope.project_ids` entry, in code points: the
/// `project_id` columns are 255 wide.
pub const MAX_PROJECT_ID: usize = 255; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.

/// The prefix of a project URN, `yadgar:project:<uuid>` (common.proto,
/// ADR-1781). Only the prefix is checked, as task-db does: the proto states
/// the prefix, not the id after it.
const PROJECT_URN_PREFIX: &str = "yadgar:project:";

/// The caller-supplied scope strings, checked before any connection is taken
/// and before the read set. Each refusal is `INVALID_ARGUMENT` naming the
/// field. Lengths count code points, never bytes.
///
/// DEMAND WHAT YOU READ (ADR-1921, stated in common.proto `Scope` since proto
/// v21.0.0): every RPC that calls this reads `user_id` (the owner arm, the
/// owner stamp, the claim key), so an empty one is refused, or every
/// empty-user caller would share one identity. An empty `team_ids` entry
/// would match a `team_id = ''` row, and every `project_ids` entry is bound
/// into `project_id IN (...)`, so each is a project URN. An empty
/// `project_id` is not refused: the proto states that refusal for task-db
/// alone. (`validate::scope_widths` still bounds `user_id` and `project_id`
/// on the write paths, as it did before.)
fn scope_bounds(scope: &Scope) -> Result<(), Status> {
    if scope.user_id.is_empty() {
        return Err(Status::invalid_argument(
            "scope.user_id is required and is attested by the gateway",
        ));
    }
    bound("scope.user_id", &scope.user_id, MAX_USER_ID)?;
    bound("scope.project_id", &scope.project_id, MAX_PROJECT_ID)?;
    bound("scope.request_id", &scope.request_id, MAX_REQUEST_ID)?;
    bound("scope.instance_id", &scope.instance_id, MAX_INSTANCE_ID)?;
    if scope.team_ids.len() > MAX_TEAM_IDS {
        return Err(Status::invalid_argument(format!(
            "scope.team_ids holds {} ids; at most {MAX_TEAM_IDS} are allowed",
            scope.team_ids.len()
        )));
    }
    for team in &scope.team_ids {
        if team.is_empty() {
            return Err(Status::invalid_argument(
                "scope.team_ids holds an empty entry; every entry is a team id",
            ));
        }
        bound("scope.team_ids", team, MAX_TEAM_ID)?;
    }
    for project in &scope.project_ids {
        if !project.starts_with(PROJECT_URN_PREFIX) {
            return Err(Status::invalid_argument(format!(
                "scope.project_ids holds an entry that is not a project id starting with \
                 \"{PROJECT_URN_PREFIX}\""
            )));
        }
        bound("scope.project_ids", project, MAX_PROJECT_ID)?;
    }
    Ok(())
}

fn bound(field: &str, value: &str, max: usize) -> Result<(), Status> {
    let n = value.chars().count();
    if n > max {
        return Err(Status::invalid_argument(format!(
            "{field} is {n} code points; at most {max} are allowed"
        )));
    }
    Ok(())
}

/// PostgreSQL `TEXT` cannot hold U+0000, and the server refuses such a bound
/// value with SQLSTATE 22021, which would answer `INTERNAL`. Every caller
/// string is checked before any statement, so it answers `INVALID_ARGUMENT`
/// naming the field instead.
pub fn no_nul(field: &str, value: &str) -> Result<(), Status> {
    if value.contains('\0') {
        return Err(Status::invalid_argument(format!(
            "{field} contains U+0000, which memory-db cannot store"
        )));
    }
    Ok(())
}

/// The most project ids one read set may hold (`Scope.project_ids`), as
/// task-db states it.
const MAX_PROJECT_IDS: usize = 1024; // ADR-0569-EXCEPTION(CB): contract bound the proto lets a -db state, not a knob.

/// The projects a READ matches (ADR-1785): `scope.project_ids`, or
/// `{scope.project_id}` when the set is empty. Every member is a URN, matched
/// by equality (ADR-1781); this store never expands anything and never
/// matches a prefix.
fn read_set_of(scope: &Scope) -> Result<Vec<String>, Status> {
    let set = &scope.project_ids;
    if set.is_empty() {
        return Ok(vec![scope.project_id.clone()]);
    }
    if set.len() > MAX_PROJECT_IDS {
        return Err(Status::invalid_argument(format!(
            "scope.project_ids holds {} ids; at most {MAX_PROJECT_IDS} are allowed",
            set.len()
        )));
    }
    if !set.contains(&scope.project_id) {
        return Err(Status::invalid_argument(
            "scope.project_ids does not hold scope.project_id; the read set must contain \
             the resolved project",
        ));
    }
    Ok(set.clone())
}

/// Copy the scope fields a record needs, before the request is consumed.
///
/// Empty strings when the scope is absent: the call is refused on its own
/// merits, and telemetry must never be the thing that fails a request (D67).
pub fn tel_scope(scope: &Option<Scope>) -> yadgar_telemetry::observe::Scope {
    let field = |f: fn(&Scope) -> &String| scope.as_ref().map(f).cloned().unwrap_or_default();
    yadgar_telemetry::observe::Scope {
        request_id: field(|s| &s.request_id),
        instance_id: field(|s| &s.instance_id),
        user_id: field(|s| &s.user_id),
        project_id: field(|s| &s.project_id),
    }
}

/// What one caller can read, on both axes.
///
/// Scoping is TWO-DIMENSIONAL and the axes are independent (D53): visibility
/// says WHO may see a record, the project says WHERE it lives, and a record
/// has to pass on both. They are two predicates joined by AND and never one.
pub struct Reach {
    project: String,
    /// The read set: the projects the project axis matches.
    projects: Vec<String>,
    user: String,
    teams: Vec<String>,
    /// ADR-0522's setting, carried UNRESOLVED until [`Reach::readable`].
    setting: Option<InheritedSetting>,
    project_arm: ProjectArm,
}

impl Reach {
    /// The reach of a READ: every project in the read set.
    pub fn read(scope: &Scope, project_arm: ProjectArm) -> Result<Self, Status> {
        Ok(Self {
            project: scope.project_id.clone(),
            projects: read_set_of(scope)?,
            user: scope.user_id.clone(),
            teams: scope.team_ids.clone(),
            setting: scope.owner_reads_own_record.clone(),
            project_arm,
        })
    }

    /// The predicate AS A READ SEES IT: the project axis, the D12 ladder with
    /// the PROJECT arm, ADR-0522's arm, and [`LIVE`].
    ///
    /// Fallible because ADR-0522's setting can name no policy, and a store may
    /// not choose one on its behalf. It is resolved here, before any statement
    /// is built or any connection taken.
    pub fn readable(&self) -> Result<Readable<'_>, Status> {
        Ok(Readable {
            reach: self,
            owner: owner_reach(&self.setting)?,
        })
    }

    /// The project axis: set membership over URNs, one placeholder per member.
    fn within(&self, query: &mut Builder) {
        query.push("project_id IN (");
        let mut members = query.separated(", ");
        for project in &self.projects {
            members.push_bind(project.clone());
        }
        query.push(")");
    }

    /// The D12 ladder, plus the PROJECT arm where the chart turns it on.
    ///
    /// The PRIVATE rung is "anything that is not TEAM or ORG", never
    /// `visibility = PRIVATE`. That rung is what makes a PROJECT row owner-only
    /// while the PROJECT arm is off, and what makes a stored value nobody
    /// anticipated (9, say) owner-only for ever: memory-db has no heal
    /// migration, and an unknown value reads as PRIVATE.
    ///
    /// **THE PROJECT ARM IS PINNED TO `scope.project_id` BY EQUALITY, NOT TO
    /// THE READ SET.** ADR-1672 makes a PROJECT memory readable by members of
    /// ITS project, and the gateway attests membership of `scope.project_id`
    /// alone (MO17 (a)). The read set names projects the caller may read
    /// records of, not projects whose PROJECT memories it may read.
    fn visible(&self, query: &mut Builder) {
        let (team, org, project) = (
            Visibility::Team as i16,
            Visibility::Org as i16,
            Visibility::Project as i16,
        );
        query.push(format!(
            "(visibility = {org} OR (visibility NOT IN ({team}, {org}) AND owner_user_id = "
        ));
        query.push_bind(self.user.clone());
        query.push(")");
        // An empty team list drops the TEAM arm entirely: `IN ()` is a syntax
        // error, and `visibility = 2` alone would show every team record.
        if !self.teams.is_empty() {
            query.push(format!(" OR (visibility = {team} AND team_id IN ("));
            let mut teams = query.separated(", ");
            for t in &self.teams {
                teams.push_bind(t.clone());
            }
            query.push("))");
        }
        // NO ARM WITHOUT A PROJECT. An empty `project_id` names no project
        // whose members the gateway checked, and `project_id = ''` would make
        // every project-less PROJECT row readable by every project-less caller.
        if self.project_arm.is_on() && !self.project.is_empty() {
            query.push(format!(" OR (visibility = {project} AND project_id = "));
            query.push_bind(self.project.clone());
            query.push(")");
        }
        query.push(")");
    }
}

/// A read's whole predicate, with ADR-0522's setting already resolved.
///
/// **ONE VALUE, SO THE RESOLUTION CANNOT BE SKIPPED.** Nothing can push a read
/// predicate without first passing [`Reach::readable`], which is where an
/// unstated setting is refused.
pub struct Readable<'a> {
    reach: &'a Reach,
    owner: OwnerReach,
}

impl Readable<'_> {
    /// Push `project axis AND (ladder [OR ADR-0522's arm]) AND LIVE`.
    ///
    /// ADR-0522's arm is appended INSIDE the visibility group and [`LIVE`]
    /// OUTSIDE it: an arm written after `LIVE` without the parentheses would
    /// let an owner read their own deleted or expired record.
    pub fn push(&self, query: &mut Builder) {
        self.reach.within(query);
        query.push(" AND (");
        self.reach.visible(query);
        self.push_owner_arm(query);
        query.push(") AND ");
        query.push(LIVE);
    }

    /// ADR-0522's arm, keyed on the ROW's `team_id`. Three shapes, and the
    /// empty one renders nothing rather than an arm no row can satisfy.
    fn push_owner_arm(&self, query: &mut Builder) {
        let owner = &self.owner;
        if owner.reaches_nothing() {
            return;
        }
        query.push(" OR (owner_user_id = ");
        query.push_bind(self.reach.user.clone());
        if !owner.exceptions().is_empty() {
            // The exceptions are the teams whose answer DIFFERS from the
            // default, so the operator follows the default: where ownership
            // reaches by default the arm SUBTRACTS them, and where it does not
            // the arm is the only thing that grants them.
            let operator = if owner.default_on() { "NOT IN" } else { "IN" };
            query.push(format!(" AND team_id {operator} ("));
            let mut teams = query.separated(", ");
            for t in owner.exceptions() {
                teams.push_bind(t.clone());
            }
            query.push(")");
        }
        query.push(")");
    }
}

#[cfg(test)]
mod tests;
