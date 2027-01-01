//! The read predicate's scope rules: the attested scope, ADR-0522's setting,
//! and the project axis by URN equality over the read set (ADR-1781,
//! ADR-1785). No subtree or prefix matching: #1128 records that the plan's
//! "scope `acme` reaches `acme/a`" criterion is superseded by equality.

mod support;

use std::collections::HashMap;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::common::v1::{
    InheritedSetting, ScopeProjectClass, SettingValue, Visibility,
};

#[tokio::test]
async fn every_read_refuses_a_scope_whose_setting_states_nothing() {
    let world = World::fresh("memory_db_scope_setting_absent").await;
    let id = world.created(&s1(), c1()).await;
    let unstated = [
        None,
        Some(InheritedSetting {
            org_value: SettingValue::Unspecified as i32,
            org_locked: true,
            team_override: HashMap::new(),
        }),
    ];
    for setting in unstated {
        let mut s = s1();
        s.owner_reads_own_record = setting;
        let get = world.get(&s, &id).await.expect_err("GetMemory");
        let batch = world
            .batch(&s, std::slice::from_ref(&id))
            .await
            .expect_err("BatchGetMemories");
        let list = world.list(&s, 0, "").await.expect_err("ListMemories");
        for (rpc, status) in [("get", get), ("batch", batch), ("list", list)] {
            assert_eq!(status.code(), Code::InvalidArgument, "{rpc}");
            assert!(
                status.message().contains("owner_reads_own_record"),
                "{rpc}: {status:?}"
            );
        }
    }
}

#[tokio::test]
async fn an_absent_scope_is_refused_on_every_read() {
    use tonic::Request;
    use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
    use yadgar_memory_db::pb::yadgar::memory::v1::*;
    let world = World::fresh("memory_db_scope_absent").await;
    let get = world
        .db
        .get_memory(Request::new(GetMemoryRequest::default()))
        .await;
    let batch = world
        .db
        .batch_get_memories(Request::new(BatchGetMemoriesRequest::default()))
        .await;
    let list = world
        .db
        .list_memories(Request::new(ListMemoriesRequest::default()))
        .await;
    assert_eq!(get.unwrap_err().code(), Code::InvalidArgument);
    assert_eq!(batch.unwrap_err().code(), Code::InvalidArgument);
    assert_eq!(list.unwrap_err().code(), Code::InvalidArgument);
}

#[tokio::test]
async fn an_org_record_is_not_reached_from_a_parent_project_urn() {
    let world = World::fresh("memory_db_scope_no_subtree").await;
    let id = world
        .created(&s1(), with_visibility(c1(), Visibility::Org, ""))
        .await;
    let parent = scope(U1, P_ACME, ScopeProjectClass::Org);
    assert_eq!(
        world.get(&parent, &id).await.unwrap_err().code(),
        Code::NotFound,
        "a project id is matched by equality, never as a prefix (ADR-1781)"
    );
    // The gateway expands a parent name into the read set; then it reaches.
    let mut expanded = parent.clone();
    expanded.project_ids = vec![P_ACME.into(), P_A.into()];
    world
        .get(&expanded, &id)
        .await
        .expect("P_A is in the read set");
}

#[tokio::test]
async fn a_read_set_without_the_scope_project_or_over_1024_is_refused() {
    let world = World::fresh("memory_db_scope_read_set").await;
    let mut s = s1();
    s.project_ids = vec![P_B.into()];
    assert_eq!(
        world.list(&s, 0, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut s = s1();
    s.project_ids = (0..1025)
        .map(|i| format!("yadgar:project:p{i}"))
        .chain([P_A.to_string()])
        .collect();
    let status = world.list(&s, 0, "").await.expect_err("1,026 ids");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("1026"), "{status:?}"); // Exactly 1,024 is allowed.
    let mut s = s1();
    s.project_ids = (0..1023)
        .map(|i| format!("yadgar:project:p{i}"))
        .chain([P_A.to_string()])
        .collect();
    world.list(&s, 0, "").await.expect("1,024 ids");
}

#[tokio::test]
async fn a_team_record_reads_for_a_teammate_and_not_for_an_outsider() {
    let world = World::fresh("memory_db_scope_team").await;
    let id = world
        .created(&s1(), with_visibility(c1(), Visibility::Team, "t1"))
        .await;
    world
        .get(&scope(U2, P_A, ScopeProjectClass::Org), &id)
        .await
        .expect("u2 is in t1");
    let mut outsider = scope(U2, P_A, ScopeProjectClass::Org);
    outsider.team_ids = vec!["t2".into()];
    assert_eq!(
        world.get(&outsider, &id).await.unwrap_err().code(),
        Code::NotFound
    );
    let mut none = outsider.clone();
    none.team_ids.clear();
    assert_eq!(
        world.get(&none, &id).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn adr_0522_the_owner_outside_the_team_reads_only_when_the_setting_grants_it() {
    let world = World::fresh("memory_db_scope_adr_0522").await;
    let id = world
        .created(&s1(), with_visibility(c1(), Visibility::Team, "t1"))
        .await;
    let mut left = s1();
    left.team_ids.clear();
    world
        .get(&left, &id)
        .await
        .expect("ON: the owner reads their team record");
    left.owner_reads_own_record = Some(InheritedSetting {
        org_value: SettingValue::Off as i32,
        org_locked: true,
        team_override: HashMap::new(),
    });
    assert_eq!(
        world.get(&left, &id).await.unwrap_err().code(),
        Code::NotFound
    );
    // OFF at the org, ON for t1 by override: the arm grants t1 only.
    left.owner_reads_own_record = Some(InheritedSetting {
        org_value: SettingValue::Off as i32,
        org_locked: false,
        team_override: HashMap::from([("t1".to_string(), SettingValue::On as i32)]),
    });
    world
        .get(&left, &id)
        .await
        .expect("t1's override grants it");
    // ON at the org, OFF for t1: the arm subtracts t1.
    left.owner_reads_own_record = Some(InheritedSetting {
        org_value: SettingValue::On as i32,
        org_locked: false,
        team_override: HashMap::from([("t1".to_string(), SettingValue::Off as i32)]),
    });
    assert_eq!(
        world.get(&left, &id).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn a_nul_in_a_read_id_or_token_is_invalid_argument() {
    let world = World::fresh("memory_db_scope_nul_read").await;
    assert_eq!(
        world.get(&s1(), "x\0").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(
        world
            .batch(&s1(), &["x\0".to_string()])
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        world.list(&s1(), 0, "x\0").await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let mut s = s1();
    s.team_ids = vec!["t\0".into()];
    assert_eq!(
        world.list(&s, 0, "").await.unwrap_err().code(),
        Code::InvalidArgument
    );
}
