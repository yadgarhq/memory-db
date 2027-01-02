//! `retention.claimDays` and `retention.tombstoneDays` in the chart (plan M21,
//! ADR-1721, ADR-1841, ADR-1851 step 3).
//!
//! Both are REQUIRED integers with no default in `values.yaml`: ADR-1851 lands
//! a new required key in three releases, and this is the third. The schema
//! requires the block at the root and both keys inside it, so a render without
//! either is refused, and the binary refuses to boot without either variable.
//!
//! The bounds are pinned by literals (ADR-0599), and against the constants the
//! binary refuses with, so the chart and the binary cannot drift.

use std::path::PathBuf;

use yadgar_memory_db::boot::{
    CLAIM_DAYS_CHART_KEY, CLAIM_DAYS_KEY, CLAIM_DAYS_MAX, CLAIM_DAYS_MIN, TOMBSTONE_DAYS_CHART_KEY,
    TOMBSTONE_DAYS_KEY, TOMBSTONE_DAYS_MAX, TOMBSTONE_DAYS_MIN,
};

fn read(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    std::fs::read_to_string(&path)
        .unwrap_or_else(|why| panic!("{} must be readable: {why}", path.display()))
}

fn schema() -> serde_json::Value {
    serde_json::from_str(&read("chart/values.schema.json")).expect("schema is JSON")
}

fn retention() -> serde_json::Value {
    schema()["properties"]["retention"].clone()
}

#[test]
fn the_retention_block_is_a_closed_object() {
    let block = retention();
    assert_eq!(block["type"], "object");
    assert_eq!(
        block["additionalProperties"], false,
        "a typo under retention is refused at render"
    );
    let mut keys: Vec<&str> = block["properties"]
        .as_object()
        .expect("properties")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, ["claimDays", "tombstoneDays"]);
}

#[test]
fn tombstone_days_is_an_integer_from_1_to_3650() {
    let leaf = &retention()["properties"]["tombstoneDays"];
    assert_eq!(leaf["type"], "integer");
    assert_eq!(leaf["minimum"], 1);
    assert_eq!(leaf["maximum"], 3650);
}

#[test]
fn claim_days_is_an_integer_from_2_to_3650() {
    let leaf = &retention()["properties"]["claimDays"];
    assert_eq!(leaf["type"], "integer");
    assert_eq!(leaf["minimum"], 2);
    assert_eq!(leaf["maximum"], 3650);
}

/// ADR-1851 step 3: the root requires the block, and the block requires both.
#[test]
fn both_keys_are_required() {
    let schema = schema();
    let block = retention();
    let mut block_required: Vec<&str> = block["required"]
        .as_array()
        .expect("retention.required")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    block_required.sort_unstable();
    assert_eq!(block_required, ["claimDays", "tombstoneDays"]);
    let root: Vec<&str> = schema["required"]
        .as_array()
        .expect("root required")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(root.contains(&"retention"), "{root:?}");
}

#[test]
fn values_yaml_ships_no_default_for_either_key() {
    let values = read("chart/values.yaml");
    let live: Vec<&str> = values
        .lines()
        .filter(|l| !l.trim_start().starts_with('#'))
        .collect();
    for needle in ["retention:", "claimDays", "tombstoneDays"] {
        assert!(
            !live.iter().any(|l| l.contains(needle)),
            "values.yaml must carry no `{needle}`: the estate sets it (ADR-1721)"
        );
    }
}

#[test]
fn the_schema_bounds_are_the_binarys() {
    let block = retention();
    let leaf = |name: &str, field: &str| block["properties"][name][field].as_u64().expect(field);
    assert_eq!(leaf("claimDays", "minimum"), u64::from(CLAIM_DAYS_MIN));
    assert_eq!(leaf("claimDays", "maximum"), u64::from(CLAIM_DAYS_MAX));
    assert_eq!(
        leaf("tombstoneDays", "minimum"),
        u64::from(TOMBSTONE_DAYS_MIN)
    );
    assert_eq!(
        leaf("tombstoneDays", "maximum"),
        u64::from(TOMBSTONE_DAYS_MAX)
    );
}

/// The variable names and chart keys are the contract between the template
/// and the binary; each is stated once in the binary and read here.
#[test]
fn the_names_are_pinned_by_literals() {
    assert_eq!(CLAIM_DAYS_KEY, "RETENTION_CLAIM_DAYS");
    assert_eq!(CLAIM_DAYS_CHART_KEY, "retention.claimDays");
    assert_eq!(TOMBSTONE_DAYS_KEY, "RETENTION_TOMBSTONE_DAYS");
    assert_eq!(TOMBSTONE_DAYS_CHART_KEY, "retention.tombstoneDays");
}

/// Each variable is rendered unconditionally, from its own key: no `with`
/// guard stands between a missing key and a missing variable.
#[test]
fn the_deployment_renders_each_variable_from_its_own_key() {
    let template = read("chart/templates/deployment.yaml");
    for (var, key) in [
        (CLAIM_DAYS_KEY, "claimDays"),
        (TOMBSTONE_DAYS_KEY, "tombstoneDays"),
    ] {
        let at = template
            .find(&format!("- name: {var}"))
            .unwrap_or_else(|| panic!("the Deployment renders {var}"));
        let before = template[..at].lines().last().unwrap_or_default();
        assert!(
            !before.contains("{{- with"),
            "{var} must not sit behind a `with` guard: {before}"
        );
        let value = template[at..].lines().nth(1).expect("value line");
        assert!(
            value.contains(&format!(".Values.retention.{key} | int64 | quote")),
            "{var} takes .Values.retention.{key}: {value}"
        );
    }
}
