use super::*;

fn env_of<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |key| {
        pairs
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.to_string())
    }
}

/// FAIL CLOSED (ADR-1851 step 1): an absent key is not an error and not a
/// default. It is "no window stated", and no sweep starts for it.
#[test]
fn absent_keys_state_no_window() {
    let retention = Retention::from_env(env_of(&[])).expect("absent is allowed");
    assert_eq!(retention.claim_days(), None);
    assert_eq!(retention.tombstone_days(), None);
    assert_eq!(retention, Retention::unset());
}

#[test]
fn stated_values_are_read_verbatim() {
    let pairs = [(CLAIM_DAYS_KEY, "30"), (TOMBSTONE_DAYS_KEY, "45")];
    let retention = Retention::from_env(env_of(&pairs)).expect("both stated");
    assert_eq!(retention.claim_days(), Some(30));
    assert_eq!(retention.tombstone_days(), Some(45));
}

#[test]
fn each_key_is_read_on_its_own() {
    let only_tombstone = [(TOMBSTONE_DAYS_KEY, "30")];
    let retention = Retention::from_env(env_of(&only_tombstone)).expect("one");
    assert_eq!(retention.claim_days(), None);
    assert_eq!(retention.tombstone_days(), Some(30));
}

#[test]
fn the_bounds_are_inclusive() {
    for (key, min, max) in [
        (CLAIM_DAYS_KEY, "2", "3650"),
        (TOMBSTONE_DAYS_KEY, "1", "3650"),
    ] {
        for value in [min, max] {
            let pairs = [(key, value)];
            Retention::from_env(env_of(&pairs)).unwrap_or_else(|e| panic!("{key}={value}: {e}"));
        }
    }
}

/// A value that is there and cannot be a window refuses the boot, naming the
/// variable, the chart key and the value.
#[test]
fn a_value_outside_the_bound_refuses_naming_the_variable_the_chart_key_and_the_value() {
    for (key, chart_key, value) in [
        (TOMBSTONE_DAYS_KEY, TOMBSTONE_DAYS_CHART_KEY, "0"),
        (TOMBSTONE_DAYS_KEY, TOMBSTONE_DAYS_CHART_KEY, "3651"),
        (CLAIM_DAYS_KEY, CLAIM_DAYS_CHART_KEY, "1"),
        (CLAIM_DAYS_KEY, CLAIM_DAYS_CHART_KEY, "0"),
        (CLAIM_DAYS_KEY, CLAIM_DAYS_CHART_KEY, "3651"),
    ] {
        let pairs = [(key, value)];
        let err = Retention::from_env(env_of(&pairs)).expect_err("out of range");
        assert!(matches!(err, BootError::OutOfRange { .. }), "{err:?}");
        let message = err.to_string();
        for needle in [key, chart_key, value] {
            assert!(
                message.contains(needle),
                "{needle:?} missing from: {message}"
            );
        }
    }
}

#[test]
fn a_value_that_is_not_a_whole_number_refuses_naming_both_keys() {
    for (key, chart_key) in [
        (CLAIM_DAYS_KEY, CLAIM_DAYS_CHART_KEY),
        (TOMBSTONE_DAYS_KEY, TOMBSTONE_DAYS_CHART_KEY),
    ] {
        for value in ["thirty", "-5", "1.5", " 30"] {
            let pairs = [(key, value)];
            let err = Retention::from_env(env_of(&pairs)).expect_err("not a number");
            assert!(
                matches!(err, BootError::Unparsable { .. }),
                "{value:?}: {err:?}"
            );
            let message = err.to_string();
            assert!(
                message.contains(key) && message.contains(chart_key),
                "{message}"
            );
        }
    }
}

/// Helm renders a nulled value as `""`. A present-but-empty variable is a
/// mistake to refuse, not an absence to read as "unset".
#[test]
fn an_empty_value_refuses_and_is_not_read_as_absent() {
    for key in [CLAIM_DAYS_KEY, TOMBSTONE_DAYS_KEY] {
        let pairs = [(key, "")];
        let err = Retention::from_env(env_of(&pairs)).expect_err("empty");
        let message = err.to_string();
        assert!(message.contains("EMPTY"), "{message}");
        assert!(message.contains(key), "{message}");
    }
}

/// One bad key refuses even when the other is fine.
#[test]
fn one_bad_key_refuses_the_pair() {
    let pairs = [(CLAIM_DAYS_KEY, "30"), (TOMBSTONE_DAYS_KEY, "0")];
    assert!(Retention::from_env(env_of(&pairs)).is_err());
}
