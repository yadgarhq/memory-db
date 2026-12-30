//! A stored row, as the two read shapes the service answers with.
//!
//! **TIMESTAMPS TRAVEL AS MICROSECONDS SINCE THE EPOCH.** PostgreSQL stores
//! `TIMESTAMPTZ` at microsecond precision, and reading it as an exact
//! `BIGINT` (`EXTRACT` returns `numeric`) needs no date-time crate in this
//! tree. The conversion to `google.protobuf.Timestamp` is [`timestamp`].

use prost_types::Timestamp;
use sqlx::postgres::PgRow;
use sqlx::types::Json;
use sqlx::Row as _;
use tonic::Status;

use crate::pb::yadgar::common::v1::Meta;
use crate::pb::yadgar::memory::v1::{Memory, MemorySummary};
use crate::sql::internal;

/// `col` as microseconds since the epoch, named `alias`.
macro_rules! micros {
    ($col:literal, $alias:literal) => {
        concat!(
            "(EXTRACT(EPOCH FROM ",
            $col,
            ") * 1000000)::BIGINT AS ",
            $alias
        )
    };
}

/// Every column [`memory`] reads.
pub const COLUMNS: &str = concat!(
    "id, version, project_id, owner_user_id, team_id, visibility, created_by, updated_by, ",
    micros!("created_at", "created_us"),
    ", ",
    micros!("updated_at", "updated_us"),
    ", content, tags, derived_from, source_path, provenance_agent, heat, stability, is_anchor, \
     anchor_reason, ",
    micros!("valid_until", "valid_until_us"),
);

/// Every column [`summary`] reads: never `content` (D48).
pub const SUMMARY_COLUMNS: &str = concat!(
    "id, version, tags, source_path, is_anchor, visibility, ",
    micros!("valid_until", "valid_until_us"),
    ", ",
    micros!("updated_at", "updated_us"),
);

/// Microseconds since the epoch as a protobuf timestamp.
pub fn timestamp(micros: i64) -> Timestamp {
    Timestamp {
        seconds: micros.div_euclid(1_000_000),
        nanos: (micros.rem_euclid(1_000_000) * 1_000) as i32,
    }
}

pub fn memory(row: &PgRow) -> Result<Memory, Status> {
    let tags: Json<Vec<String>> = row.try_get("tags").map_err(internal)?;
    let derived_from: Json<Vec<String>> = row.try_get("derived_from").map_err(internal)?;
    let owner: String = row.try_get("owner_user_id").map_err(internal)?;
    Ok(Memory {
        meta: Some(Meta {
            id: row.try_get("id").map_err(internal)?,
            version: version(row)?,
            project_id: row.try_get("project_id").map_err(internal)?,
            owner_user_id: owner,
            team_id: row.try_get("team_id").map_err(internal)?,
            // Returned as stored, an unknown number included: proto3 enums are
            // open. The read predicate already treated it as PRIVATE.
            visibility: i32::from(row.try_get::<i16, _>("visibility").map_err(internal)?),
            created_by: row.try_get("created_by").map_err(internal)?,
            updated_by: row.try_get("updated_by").map_err(internal)?,
            created_at: Some(timestamp(row.try_get("created_us").map_err(internal)?)),
            updated_at: Some(timestamp(row.try_get("updated_us").map_err(internal)?)),
            // Every read filters `deleted_at IS NULL`, so a returned row is live.
            deleted_at: None,
            derived_from: derived_from.0,
        }),
        content: row.try_get("content").map_err(internal)?,
        tags: tags.0,
        source_path: row.try_get("source_path").map_err(internal)?,
        provenance_agent: row.try_get("provenance_agent").map_err(internal)?,
        heat: row.try_get("heat").map_err(internal)?,
        stability: row.try_get("stability").map_err(internal)?,
        is_anchor: row.try_get("is_anchor").map_err(internal)?,
        valid_until: valid_until(row)?,
        anchor_reason: row.try_get("anchor_reason").map_err(internal)?,
    })
}

pub fn summary(row: &PgRow) -> Result<MemorySummary, Status> {
    let tags: Json<Vec<String>> = row.try_get("tags").map_err(internal)?;
    Ok(MemorySummary {
        id: row.try_get("id").map_err(internal)?,
        version: version(row)?,
        tags: tags.0,
        source_path: row.try_get("source_path").map_err(internal)?,
        is_anchor: row.try_get("is_anchor").map_err(internal)?,
        valid_until: valid_until(row)?,
        visibility: i32::from(row.try_get::<i16, _>("visibility").map_err(internal)?),
        updated_at: Some(timestamp(row.try_get("updated_us").map_err(internal)?)),
    })
}

fn version(row: &PgRow) -> Result<u64, Status> {
    let v: i64 = row.try_get("version").map_err(internal)?;
    // The column's CHECK holds it at 1 or more.
    u64::try_from(v).map_err(|_| Status::internal("storage error"))
}

fn valid_until(row: &PgRow) -> Result<Option<Timestamp>, Status> {
    let us: Option<i64> = row.try_get("valid_until_us").map_err(internal)?;
    Ok(us.map(timestamp))
}

#[cfg(test)]
mod tests {
    use super::timestamp;

    #[test]
    fn microseconds_become_seconds_and_nanos() {
        let t = timestamp(1_700_000_000_123_456);
        assert_eq!((t.seconds, t.nanos), (1_700_000_000, 123_456_000));
    }

    #[test]
    fn a_time_before_the_epoch_keeps_nanos_non_negative() {
        let t = timestamp(-1);
        assert_eq!((t.seconds, t.nanos), (-1, 999_999_000));
    }
}
