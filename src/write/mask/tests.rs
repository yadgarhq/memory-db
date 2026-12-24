//! Which paths an `update_mask` may name, and the checks on masked values.

use prost_types::FieldMask;
use tonic::Code;

use super::{of, Field};
use crate::pb::yadgar::memory::v1::Memory;

fn mask(paths: &[&str]) -> FieldMask {
    FieldMask {
        paths: paths.iter().map(|p| (*p).to_string()).collect(),
    }
}

#[test]
fn all_is_sorted_by_path_and_complete() {
    let paths: Vec<_> = Field::ALL.map(Field::path).to_vec();
    let mut sorted = paths.clone();
    sorted.sort();
    assert_eq!(paths, sorted, "the variant order is the path order");
    assert_eq!(
        paths,
        [
            "anchor_reason",
            "content",
            "heat",
            "is_anchor",
            "provenance_agent",
            "source_path",
            "stability",
            "tags",
            "valid_until"
        ]
    );
}

#[test]
fn an_absent_or_empty_mask_is_refused() {
    let m = Memory::default();
    assert_eq!(of(None, &m).unwrap_err().code(), Code::InvalidArgument);
    assert_eq!(
        of(Some(&mask(&[])), &m).unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[test]
fn a_path_outside_the_allowed_set_is_refused_naming_it() {
    for bad in [
        "meta.visibility",
        "meta.team_id",
        "number",
        "meta",
        "id",
        "version",
        "embedding",
        "",
        "content ",
    ] {
        let status = of(Some(&mask(&["content", bad])), &Memory::default()).unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{bad:?}");
        assert!(
            status.message().contains(&format!("{bad:?}")),
            "{bad:?}: {status:?}"
        );
    }
}

#[test]
fn the_paths_are_sorted_and_distinct() {
    let got = of(
        Some(&mask(&["tags", "content", "tags", "heat"])),
        &Memory::default(),
    )
    .expect("valid");
    assert_eq!(got.fields, vec![Field::Content, Field::Heat, Field::Tags]);
}

#[test]
fn every_allowed_path_is_accepted() {
    for field in Field::ALL {
        of(Some(&mask(&[field.path()])), &Memory::default())
            .unwrap_or_else(|e| panic!("{field:?}: {e:?}"));
    }
}

#[test]
fn a_masked_value_is_checked_and_an_unmasked_one_is_not() {
    let bad = Memory {
        content: "\0".into(),
        heat: f64::NAN,
        stability: f64::NEG_INFINITY,
        anchor_reason: Some("r".repeat(1025)),
        valid_until: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: -1,
        }),
        ..Default::default()
    };
    for path in [
        "content",
        "heat",
        "stability",
        "anchor_reason",
        "valid_until",
    ] {
        assert_eq!(
            of(Some(&mask(&[path])), &bad).unwrap_err().code(),
            Code::InvalidArgument,
            "{path}"
        );
    }
    of(Some(&mask(&["tags"])), &bad).expect("only tags is read");
}

#[test]
fn a_masked_valid_until_is_carried_in_microseconds() {
    let m = Memory {
        valid_until: Some(prost_types::Timestamp {
            seconds: 10,
            nanos: 2_500,
        }),
        ..Default::default()
    };
    let got = of(Some(&mask(&["valid_until"])), &m).expect("valid");
    assert_eq!(got.valid_until, Some((10, 2)));
    let unset = of(Some(&mask(&["valid_until"])), &Memory::default()).expect("valid");
    assert_eq!(unset.valid_until, None, "unset clears");
}

#[test]
fn clearing_is_anchor_beside_a_reason_is_not_refused() {
    let both = Memory {
        is_anchor: false,
        anchor_reason: Some("r".into()),
        ..Default::default()
    };
    let got = of(Some(&mask(&["is_anchor", "anchor_reason"])), &both)
        .expect("not refused: clearing is_anchor clears the reason");
    assert!(got.clears_anchor(&both));
    let anchored = Memory {
        is_anchor: true,
        ..both.clone()
    };
    assert!(!of(Some(&mask(&["is_anchor"])), &anchored)
        .expect("valid")
        .clears_anchor(&anchored));
    assert!(
        !of(Some(&mask(&["anchor_reason"])), &both)
            .expect("valid")
            .clears_anchor(&both),
        "is_anchor unmasked clears nothing"
    );
    of(Some(&mask(&["anchor_reason"])), &both).expect("a reason without is_anchor");
}
