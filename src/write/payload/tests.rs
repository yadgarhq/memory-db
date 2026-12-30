//! The payloads D9 fingerprints, field by field.

use super::{create, delete, update};
use crate::pb::yadgar::common::v1::Meta;
use crate::pb::yadgar::memory::v1::Memory;
use crate::write::mask::{self, Field};

fn base() -> Memory {
    Memory {
        content: "c1".into(),
        tags: vec!["T1".into(), "T2".into()],
        ..Default::default()
    }
}

#[test]
fn each_covered_field_changes_the_payload() {
    let b = create(&base());
    let variants: Vec<Memory> = vec![
        Memory {
            content: "c2".into(),
            ..base()
        },
        Memory {
            tags: vec!["T2".into(), "T1".into()],
            ..base()
        },
        Memory {
            tags: vec!["T1T2".into()],
            ..base()
        },
        Memory {
            source_path: Some(String::new()),
            ..base()
        },
        Memory {
            provenance_agent: Some("a".into()),
            ..base()
        },
        Memory {
            is_anchor: true,
            ..base()
        },
        Memory {
            anchor_reason: Some("r".into()),
            ..base()
        },
        Memory {
            valid_until: Some(prost_types::Timestamp {
                seconds: 1,
                nanos: 0,
            }),
            ..base()
        },
        Memory {
            meta: Some(Meta {
                visibility: 1,
                ..Default::default()
            }),
            ..base()
        },
        Memory {
            meta: Some(Meta {
                team_id: "t1".into(),
                ..Default::default()
            }),
            ..base()
        },
        Memory {
            meta: Some(Meta {
                derived_from: vec!["yadgar:memory:a".into()],
                ..Default::default()
            }),
            ..base()
        },
        Memory {
            meta: Some(Meta {
                derived_from: vec!["yadgar:memory:b".into()],
                ..Default::default()
            }),
            ..base()
        },
        Memory {
            meta: Some(Meta {
                derived_from: vec!["yadgar:memory:a".into(), "yadgar:memory:b".into()],
                ..Default::default()
            }),
            ..base()
        },
        Memory {
            meta: Some(Meta {
                derived_from: vec!["yadgar:memory:b".into(), "yadgar:memory:a".into()],
                ..Default::default()
            }),
            ..base()
        },
        Memory {
            meta: Some(Meta {
                derived_from: vec!["yadgar:memory:ayadgar:memory:b".into()],
                ..Default::default()
            }),
            ..base()
        },
    ];
    for (i, v) in variants.iter().enumerate() {
        assert_ne!(create(v), b, "variant {i} must not share the base payload");
        for (j, w) in variants.iter().enumerate().skip(i + 1) {
            assert_ne!(create(v), create(w), "variants {i} and {j} must differ");
        }
    }
}

#[test]
fn ignored_meta_fields_do_not_change_the_payload() {
    let ignored = Memory {
        meta: Some(Meta {
            id: "yadgar:memory:x".into(),
            version: 9,
            created_at: Some(prost_types::Timestamp {
                seconds: 5,
                nanos: 0,
            }),
            ..Default::default()
        }),
        ..base()
    };
    assert_eq!(create(&ignored), create(&base()));
}

fn mask_of(paths: &[&str], memory: &Memory) -> mask::Mask {
    mask::of(
        Some(&prost_types::FieldMask {
            paths: paths.iter().map(|p| (*p).to_string()).collect(),
        }),
        memory,
    )
    .expect("a valid mask")
}

fn every_value() -> Memory {
    Memory {
        content: "c".into(),
        tags: vec!["t".into()],
        source_path: Some("s".into()),
        provenance_agent: Some("p".into()),
        is_anchor: true,
        anchor_reason: Some("r".into()),
        valid_until: Some(prost_types::Timestamp {
            seconds: 1,
            nanos: 0,
        }),
        heat: 2.0,
        stability: 0.5,
        ..Default::default()
    }
}

#[test]
fn the_update_payload_ignores_the_order_and_repetition_of_paths() {
    let m = every_value();
    let a = update("i", 1, &mask_of(&["content", "heat"], &m), &m);
    let b = update("i", 1, &mask_of(&["heat", "content", "heat"], &m), &m);
    assert_eq!(a, b);
}

#[test]
fn the_update_payload_ignores_unmasked_values() {
    let m = every_value();
    let other = Memory {
        tags: vec!["other".into()],
        heat: 9.0,
        anchor_reason: None,
        ..every_value()
    };
    let mask = mask_of(&["content"], &m);
    assert_eq!(update("i", 1, &mask, &m), update("i", 1, &mask, &other));
}

#[test]
fn each_masked_value_id_and_version_change_the_update_payload() {
    let m = every_value();
    let base =
        |memory: &Memory, field: Field| update("i", 1, &mask_of(&[field.path()], memory), memory);
    let changed: [(Field, Memory); 9] = [
        (
            Field::Content,
            Memory {
                content: "d".into(),
                ..every_value()
            },
        ),
        (
            Field::Tags,
            Memory {
                tags: vec![],
                ..every_value()
            },
        ),
        (
            Field::SourcePath,
            Memory {
                source_path: None,
                ..every_value()
            },
        ),
        (
            Field::ProvenanceAgent,
            Memory {
                provenance_agent: Some(String::new()),
                ..every_value()
            },
        ),
        (
            Field::IsAnchor,
            Memory {
                is_anchor: false,
                anchor_reason: None,
                ..every_value()
            },
        ),
        (
            Field::AnchorReason,
            Memory {
                anchor_reason: None,
                ..every_value()
            },
        ),
        (
            Field::ValidUntil,
            Memory {
                valid_until: None,
                ..every_value()
            },
        ),
        (
            Field::Heat,
            Memory {
                heat: 2.5,
                ..every_value()
            },
        ),
        (
            Field::Stability,
            Memory {
                stability: 0.0,
                ..every_value()
            },
        ),
    ];
    for (field, other) in &changed {
        assert_ne!(base(&m, *field), base(other, *field), "{field:?}");
    }
    let mask = mask_of(&["content"], &m);
    assert_ne!(update("i", 1, &mask, &m), update("j", 1, &mask, &m));
    assert_ne!(update("i", 1, &mask, &m), update("i", 2, &mask, &m));
    // Another path set is another payload, even over equal values.
    assert_ne!(
        update("i", 1, &mask, &m),
        update("i", 1, &mask_of(&["content", "tags"], &m), &m)
    );
}

#[test]
fn the_delete_payload_is_the_id_and_the_version() {
    assert_eq!(delete("i", 1), delete("i", 1));
    assert_ne!(delete("i", 1), delete("j", 1));
    assert_ne!(delete("i", 1), delete("i", 2));
}
