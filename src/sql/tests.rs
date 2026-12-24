//! The predicate's SHAPE, without an engine. The behaviour is pinned through
//! the service in `tests/visibility.rs`, `tests/scope.rs` and
//! `tests/expiry.rs`; these pin the parts a reader would otherwise have to
//! take on trust: where each arm sits and which placeholders it takes.

use std::collections::HashMap;

use super::{Builder, Reach, LIVE};
use crate::pb::yadgar::common::v1::{InheritedSetting, Scope, SettingValue};
use crate::project_arm::ProjectArm;

fn scope(setting: SettingValue, teams: &[&str]) -> Scope {
    Scope {
        user_id: "u1".into(),
        project_id: "p".into(),
        team_ids: teams.iter().map(|t| t.to_string()).collect(),
        owner_reads_own_record: Some(InheritedSetting {
            org_value: setting as i32,
            org_locked: true,
            team_override: HashMap::new(),
        }),
        ..Default::default()
    }
}

fn render(scope: &Scope, arm: ProjectArm) -> String {
    let reach = Reach::read(scope, arm).expect("reach");
    let readable = reach.readable().expect("readable");
    let mut query = Builder::new("");
    readable.push(&mut query);
    query.sql().as_str().to_string()
}

#[test]
fn the_shipped_shape_with_every_arm() {
    assert_eq!(
        render(&scope(SettingValue::On, &["t1"]), ProjectArm::On),
        format!(
            "project_id IN ($1) AND ((visibility = 3 OR (visibility NOT IN (2, 3) AND \
             owner_user_id = $2) OR (visibility = 2 AND team_id IN ($3)) OR (visibility = 4 \
             AND project_id = $4)) OR (owner_user_id = $5)) AND {LIVE}"
        )
    );
}

#[test]
fn the_project_arm_is_absent_when_off() {
    let sql = render(&scope(SettingValue::On, &["t1"]), ProjectArm::Off);
    assert!(!sql.contains("visibility = 4"), "{sql}");
}

#[test]
fn no_team_and_no_owner_arm_render_nothing() {
    let sql = render(&scope(SettingValue::Off, &[]), ProjectArm::Off);
    assert_eq!(
        sql,
        format!(
            "project_id IN ($1) AND ((visibility = 3 OR (visibility NOT IN (2, 3) AND \
             owner_user_id = $2))) AND {LIVE}"
        )
    );
}

#[test]
fn an_unstated_setting_is_refused_before_any_sql() {
    let mut s = scope(SettingValue::On, &[]);
    s.owner_reads_own_record = None;
    let reach = Reach::read(&s, ProjectArm::On).expect("reach");
    let status = reach.readable().err().expect("refused");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[test]
fn the_read_set_gives_one_placeholder_per_member() {
    let mut s = scope(SettingValue::Off, &[]);
    s.project_ids = vec!["p".into(), "q".into(), "r".into()];
    let sql = render(&s, ProjectArm::Off);
    assert!(sql.starts_with("project_id IN ($1, $2, $3) AND "), "{sql}");
}

#[test]
fn no_project_arm_without_a_project() {
    let mut s = scope(SettingValue::Off, &[]);
    s.project_id = String::new();
    let sql = render(&s, ProjectArm::On);
    assert!(!sql.contains("visibility = 4"), "{sql}");
}
