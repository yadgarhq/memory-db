//! ADR-1818's default, and the explicit-visibility refusal, without an engine.

use super::{create, default_visibility, visibility};
use crate::pb::yadgar::common::v1::{Meta, Scope, ScopeProjectClass, Visibility};
use crate::pb::yadgar::memory::v1::Memory;

fn scope(project: &str, class: i32) -> Scope {
    Scope {
        project_id: project.into(),
        project_class: class,
        ..Default::default()
    }
}

#[test]
fn the_default_is_project_only_for_an_org_class_with_a_project() {
    let org = ScopeProjectClass::Org as i32;
    let owned = ScopeProjectClass::Owned as i32;
    let unspecified = ScopeProjectClass::Unspecified as i32;
    let cases = [
        (scope("p", org), Visibility::Project),
        (scope("", org), Visibility::Private),
        (scope("p", owned), Visibility::Private),
        (scope("p", unspecified), Visibility::Private),
        (scope("p", 99), Visibility::Private),
        (scope("p", -1), Visibility::Private),
    ];
    for (s, want) in cases {
        assert_eq!(default_visibility(&s), want, "{s:?}");
    }
}

#[test]
fn an_explicit_visibility_is_kept_whatever_the_class() {
    let s = scope("p", ScopeProjectClass::Owned as i32);
    for v in [
        Visibility::Private,
        Visibility::Team,
        Visibility::Org,
        Visibility::Project,
    ] {
        assert_eq!(visibility(&s, v as i32).ok(), Some(v));
    }
    assert_eq!(
        visibility(&s, 0).ok(),
        Some(Visibility::Private),
        "unset resolves by the class"
    );
}

#[test]
fn an_explicit_number_outside_the_enum_is_refused() {
    let s = scope("p", ScopeProjectClass::Org as i32);
    for n in [5, 9, -1] {
        assert_eq!(
            visibility(&s, n).unwrap_err().code(),
            tonic::Code::InvalidArgument,
            "{n}"
        );
    }
}

#[test]
fn an_explicit_project_needs_a_project() {
    let none = scope("", ScopeProjectClass::Unspecified as i32);
    let status = visibility(&none, Visibility::Project as i32).unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(status.message().contains("visibility"));
    let some = scope("p", ScopeProjectClass::Owned as i32);
    assert_eq!(
        visibility(&some, Visibility::Project as i32).ok(),
        Some(Visibility::Project)
    );
}

/// A TEAM memory for `team`, the caller being in that team.
fn team_create(team: &str) -> Result<super::Insert, tonic::Status> {
    let s = Scope {
        user_id: "u".into(),
        team_ids: vec![team.to_string()],
        ..scope("p", ScopeProjectClass::Owned as i32)
    };
    let memory = Memory {
        content: "c".into(),
        meta: Some(Meta {
            visibility: Visibility::Team as i32,
            team_id: team.into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    create(&s, &memory)
}

/// yaadgaar #1523: `memory.meta.team_id` takes every id `scope.team_ids`
/// takes, 96 code points, so the 75-code-point id of a 63-character team name
/// is accepted. The bound was 64, the old column width.
#[test]
fn a_team_memory_takes_a_team_id_up_to_the_scope_bound() {
    let real = format!("yadgar:team:{}", "a".repeat(63));
    assert_eq!(real.chars().count(), 75);
    let widest = "é".repeat(96);
    for team in [real, widest] {
        let insert = team_create(&team).unwrap_or_else(|e| panic!("{team}: {e:?}"));
        assert_eq!(insert.team_id, team);
        assert_eq!(insert.visibility, Visibility::Team);
    }
    let status = team_create(&"é".repeat(97)).err().expect("97 code points");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(
        status.message().contains("memory.meta.team_id"),
        "the refusal names the field: {status:?}"
    );
}
