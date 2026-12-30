//! `retention.claimDays` (ADR-1841) and `retention.tombstoneDays` (ADR-1721):
//! the two sweep windows (plan M21).
//!
//! **OPTIONAL IN THIS RELEASE, AND FAIL CLOSED.** Both keys are schema-required
//! with no default in the end state. ADR-1851 lands a new required key in three
//! releases, and this is the first: the chart declares each key without
//! `required`, and a key that is absent renders no variable. An absent variable
//! is `None` here, and no sweep starts for it, so nothing is deleted without a
//! window somebody stated. There is NO compiled-in default (ADR-0569): a missing
//! window never becomes a number. Step 3 makes both keys required in the chart,
//! and this reader then refuses an absent one as `database.*` knobs do.
//!
//! A value that IS there and cannot be a window refuses the boot, naming the
//! variable and the chart key: absent, empty and out of range are three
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

/// The windows the chart stated. `None` is "not stated": that sweep stays off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retention {
    claim_days: Option<u32>,
    tombstone_days: Option<u32>,
}

impl Retention {
    /// Neither window stated: no sweep starts.
    pub const fn unset() -> Self {
        Self {
            claim_days: None,
            tombstone_days: None,
        }
    }

    /// Read both windows, refusing a value that is there and unusable.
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

    /// Days an `AdjustHeat` claim is kept, if stated.
    pub const fn claim_days(&self) -> Option<u32> {
        self.claim_days
    }

    /// Days a soft-deleted memory is kept, if stated.
    pub const fn tombstone_days(&self) -> Option<u32> {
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
) -> Result<Option<u32>, BootError> {
    // ABSENT is the only "not stated". A set-but-empty variable falls through to
    // `env_parsed`, which refuses it as EMPTY.
    if env(key).is_none() {
        return Ok(None);
    }
    let days: u32 = env_parsed(env, key, chart_key)?;
    if (min..=max).contains(&days) {
        Ok(Some(days))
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
