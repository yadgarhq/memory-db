//! `retention.claimDays` and `retention.tombstoneDays` in the chart (plan M21,
//! ADR-1721, ADR-1841, ADR-1851 step 1).
//!
//! Both are declared OPTIONAL integers with no default in `values.yaml`:
//! ADR-1851 lands a new required key in three releases, and this is the first.
//! The parent chart cannot set a key this schema does not declare, so the
//! schema declares it. A key that is absent renders no variable, and the
//! binary then starts no sweep for it (fail closed: nothing is erased without
//! a stated window). Step 3 adds both keys to `required`; the criterion of
//! § M21 that reads "required" and "a render without it fails" is that step's.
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

/// ADR-1851 step 1: declared, and not required, in this release.
#[test]
fn neither_key_is_required_yet() {
    let schema = schema();
    let block = retention();
    let block_required = block.get("required").and_then(|r| r.as_array());
    assert!(
        block_required.is_none_or(|r| r.is_empty()),
        "retention.required must stay empty until step 3: {block_required:?}"
    );
    let root: Vec<&str> = schema["required"]
        .as_array()
        .expect("root required")
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    assert!(!root.contains(&"retention"), "{root:?}");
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

/// Each variable is rendered only when its key is set, and from its own key.
#[test]
fn the_deployment_renders_each_variable_only_when_set() {
    let template = read("chart/templates/deployment.yaml");
    for (var, key) in [
        (CLAIM_DAYS_KEY, "claimDays"),
        (TOMBSTONE_DAYS_KEY, "tombstoneDays"),
    ] {
        let at = template
            .find(&format!("- name: {var}"))
            .unwrap_or_else(|| panic!("the Deployment renders {var}"));
        let guard = template[..at].rfind("{{- with").expect("a `with` guard");
        let line = template[guard..].lines().next().expect("guard line");
        assert!(
            line.contains(&format!("retention | default dict).{key}")),
            "{var} is guarded by .Values.retention.{key}: {line}"
        );
        let end = template[at..].find("{{- end }}").expect("guard closes");
        assert!(
            template[at..at + end].contains("{{ . | int64 | quote }}"),
            "{var} takes the guarded value"
        );
    }
}
