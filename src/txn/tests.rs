//! `lock_wait`: the `lock_timeout` a write transaction sets, derived from the
//! caller's deadline. Pure, so no engine is needed.

use std::time::Duration;

use yadgar_dial::{Deadline, DEADLINE_MARGIN};

use super::lock_wait;

const CEILING: Duration = Duration::from_secs(13);

#[test]
fn no_caller_deadline_waits_the_ceiling() {
    assert_eq!(lock_wait(Deadline::none(), CEILING), CEILING);
}

#[test]
fn a_binding_deadline_waits_what_remains_less_the_margin() {
    let wait = lock_wait(Deadline::after(Duration::from_secs(5)), CEILING);
    assert!(wait <= Duration::from_secs(5) - DEADLINE_MARGIN, "{wait:?}");
    assert!(wait > Duration::from_secs(4), "{wait:?}");
}

#[test]
fn a_deadline_beyond_the_ceiling_waits_the_ceiling() {
    let far = Deadline::after(Duration::from_secs(600));
    assert_eq!(lock_wait(far, CEILING), CEILING);
}

#[test]
fn a_spent_deadline_waits_the_one_millisecond_floor_never_zero() {
    // `lock_timeout = 0` DISABLES the timeout in PostgreSQL: the opposite of
    // what a spent deadline means.
    assert_eq!(
        lock_wait(Deadline::after(Duration::ZERO), CEILING),
        Duration::from_millis(1)
    );
    let inside_margin = Deadline::after(DEADLINE_MARGIN / 2);
    assert_eq!(lock_wait(inside_margin, CEILING), Duration::from_millis(1));
}

#[test]
fn the_wait_never_passes_the_postgresql_limit() {
    // `lock_timeout` is an int4 of milliseconds: a larger value makes
    // `SET LOCAL` fail. An acquire timeout set outside the chart can be that
    // large.
    let limit = Duration::from_millis(2_147_483_647);
    let huge = Duration::from_secs(u32::MAX.into());
    assert_eq!(lock_wait(Deadline::none(), huge), limit);
    assert_eq!(lock_wait(Deadline::none(), limit), limit);
}
