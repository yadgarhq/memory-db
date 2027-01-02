//! `retention.claimDays` (ADR-1841) and `retention.tombstoneDays` (ADR-1721):
//! the two sweep windows (plan M21).
//!
//! **REQUIRED, WITH NO DEFAULT.** Both keys are schema-required (ADR-1851 step 3,
//! the last of the three releases that land a new required key). The chart
//! renders each variable from its key, and this reader refuses an absent one as
//! the `database.*` knobs do, naming the variable and the chart key. There is NO
//! compiled-in default (ADR-0569): a missing window never becomes a number, and
//! the binary never runs without both sweeps.
//!
//! A value that is there and cannot be a window also refuses the boot, naming
//! the variable and the chart key: absent, empty and out of range are three
//! different mistakes and read as three different sentences. Helm renders a
//! nulled value as `""`, so empty is not read as absent.
//!
//! The bounds are the chart schema's, and `tests/chart_retention.rs` pins the
//! two copies together.
//!
//! - `retention.claimDays`: 2 to 3650. Below 2 a same-day re-send stops replaying.
//! - `retention.tombstoneDays`: 1 to 3650. A window of 0 would erase a row at
//!   the first pass after its delete.

use super::{env_parsed, BootError};

pub const CLAIM_DAYS_KEY: &str = "RETENTION_CLAIM_DAYS";
pub const CLAIM_DAYS_CHART_KEY: &str = "retention.claimDays";
/// The shortest claim window: a same-day re-send still replays.
pub const CLAIM_DAYS_MIN: u32 = 2;
/// The longest window, ten years.
pub const CLAIM_DAYS_MAX: u32 = 3650;

pub const TOMBSTONE_DAYS_KEY: &str = "RETENTION_TOMBSTONE_DAYS";
pub const TOMBSTONE_DAYS_CHART_KEY: &str = "retention.tombstoneDays";
/// The shortest tombstone window: a deleted memory survives at least a day.
pub const TOMBSTONE_DAYS_MIN: u32 = 1;
/// The longest tombstone window, ten years.
pub const TOMBSTONE_DAYS_MAX: u32 = 3650;

/// The windows the chart stated. Both are always present: a value that is not
/// stated, or cannot be a window, refuses the boot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    claim_days: u32,
    tombstone_days: u32,
}

impl Retention {
    /// Read both windows, refusing one that is absent or unusable.
    ///
    /// Takes the environment as a lookup, as `pool_config` does, so a test
    /// states a whole environment without mutating the process.
    pub fn from_env(env: impl Fn(&str) -> Option<String>) -> Result<Self, BootError> {
        Ok(Self {
            claim_days: window(
                &env,
                CLAIM_DAYS_KEY,
                CLAIM_DAYS_CHART_KEY,
                CLAIM_DAYS_MIN,
                CLAIM_DAYS_MAX,
                "below 2 a same-day re-send stops replaying, and 3650 is ten years.",
            )?,
            tombstone_days: window(
                &env,
                TOMBSTONE_DAYS_KEY,
                TOMBSTONE_DAYS_CHART_KEY,
                TOMBSTONE_DAYS_MIN,
                TOMBSTONE_DAYS_MAX,
                "0 would erase a memory at the first pass after its delete, and 3650 is ten years.",
            )?,
        })
    }

    /// Days an `AdjustHeat` claim is kept.
    pub const fn claim_days(&self) -> u32 {
        self.claim_days
    }

    /// Days a soft-deleted memory is kept.
    pub const fn tombstone_days(&self) -> u32 {
        self.tombstone_days
    }
}

fn window(
    env: &impl Fn(&str) -> Option<String>,
    key: &'static str,
    chart_key: &'static str,
    min: u32,
    max: u32,
    why: &'static str,
) -> Result<u32, BootError> {
    // `env_parsed` refuses an ABSENT variable and an EMPTY one, each naming the
    // variable and the chart key.
    let days: u32 = env_parsed(env, key, chart_key)?;
    if (min..=max).contains(&days) {
        Ok(days)
    } else {
        Err(BootError::OutOfRange {
            key,
            chart_key,
            value: days,
            min,
            max,
            why,
        })
    }
}

#[cfg(test)]
mod tests;
