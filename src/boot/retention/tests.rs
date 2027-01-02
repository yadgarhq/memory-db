use super::*;

fn env_of<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
    move |key| {
        pairs
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.to_string())
    }
}

const BOTH: [(&str, &str); 2] = [(CLAIM_DAYS_KEY, "30"), (TOMBSTONE_DAYS_KEY, "45")];

/// Both windows stated, with `key` set to `value`: the other key is valid, so a
/// refusal is the one under test.
fn with<'a>(key: &'a str, value: &'a str) -> [(&'a str, &'a str); 2] {
    let other = |k: &'static str, v: &'static str| if k == key { (key, value) } else { (k, v) };
    [other(CLAIM_DAYS_KEY, "30"), other(TOMBSTONE_DAYS_KEY, "45")]
}

/// ADR-1851 step 3: both windows are required. An absent variable refuses the
/// boot, naming the variable and the chart key. No compiled-in default stands in
/// (ADR-0569), so an absence never becomes a window.
#[test]
fn absent_keys_refuse_naming_the_variable_and_the_chart_key() {
    for (key, chart_key, other) in [
        (
            CLAIM_DAYS_KEY,
            CLAIM_DAYS_CHART_KEY,
            (TOMBSTONE_DAYS_KEY, "45"),
        ),
        (
            TOMBSTONE_DAYS_KEY,
            TOMBSTONE_DAYS_CHART_KEY,
            (CLAIM_DAYS_KEY, "30"),
        ),
    ] {
        let pairs = [other];
        let err = Retention::from_env(env_of(&pairs)).expect_err("absent");
        assert!(matches!(err, BootError::MissingKnob(_)), "{err:?}");
        let message = err.to_string();
        assert!(
            message.contains(key) && message.contains(chart_key),
            "{message}"
        );
    }
    assert!(Retention::from_env(env_of(&[])).is_err(), "neither stated");
}

#[test]
fn stated_values_are_read_verbatim() {
    let retention = Retention::from_env(env_of(&BOTH)).expect("both stated");
    assert_eq!(retention.claim_days(), 30);
    assert_eq!(retention.tombstone_days(), 45);
}

#[test]
fn the_bounds_are_inclusive() {
    for (key, min, max) in [
        (CLAIM_DAYS_KEY, "2", "3650"),
        (TOMBSTONE_DAYS_KEY, "1", "3650"),
    ] {
        for value in [min, max] {
            let pairs = with(key, value);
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
        let pairs = with(key, value);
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
            let pairs = with(key, value);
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
        let pairs = with(key, "");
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
