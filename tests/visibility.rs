//! The default visibility (ADR-1818, ADR-1672) and the PROJECT read arm
//! (ADR-1672, MO17 (a)).

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::common::v1::{ScopeProjectClass, Visibility};
use yadgar_memory_db::project_arm::ProjectArm;

#[tokio::test]
async fn an_unset_visibility_stores_private_unless_the_class_is_org_with_a_project() {
    let world = World::fresh("memory_db_vis_default").await;
    let mut cases = vec![
        ("owned", scope(U1, P_A, ScopeProjectClass::Owned), 1),
        (
            "unspecified",
            scope(U1, P_A, ScopeProjectClass::Unspecified),
            1,
        ),
        ("org", scope(U1, P_A, ScopeProjectClass::Org), 4),
        (
            "org, empty project",
            scope(U1, "", ScopeProjectClass::Org),
            1,
        ),
        (
            "owned, empty project",
            scope(U1, "", ScopeProjectClass::Owned),
            1,
        ),
    ];
    let mut unknown = scope(U1, P_A, ScopeProjectClass::Org);
    unknown.project_class = 99;
    cases.push(("unknown class 99", unknown, 1));
    for (what, scope, expected) in cases {
        let meta = world
            .create(&scope, c1())
            .await
            .expect(what)
            .meta
            .expect("meta");
        assert_eq!(meta.visibility, i32::from(expected), "{what}: response");
        assert_eq!(
            world.stored_visibility(&meta.id).await,
            expected,
            "{what}: stored"
        );
    }
}

#[tokio::test]
async fn no_unset_visibility_is_ever_persisted() {
    let world = World::fresh("memory_db_vis_never_zero").await;
    for class in [0, 1, 2, 7] {
        let mut s = s1();
        s.project_class = class;
        world.create(&s, c1()).await.expect("create");
    }
    let zero: i64 = sqlx::query_scalar("SELECT count(*) FROM memory WHERE visibility = 0")
        .fetch_one(&world.pool)
        .await
        .expect("count");
    assert_eq!(zero, 0);
}

#[tokio::test]
async fn an_explicit_project_visibility_stores_4() {
    let world = World::fresh("memory_db_vis_explicit_4").await;
    let owned = scope(U1, P_A, ScopeProjectClass::Owned);
    let id = world
        .created(&owned, with_visibility(c1(), Visibility::Project, ""))
        .await;
    assert_eq!(world.stored_visibility(&id).await, 4);
}

#[tokio::test]
async fn with_the_arm_on_a_project_record_reads_inside_its_project_only() {
    let world = World::fresh("memory_db_vis_arm_on").await;
    let id = world.created(&s1(), c1()).await;
    assert_eq!(world.stored_visibility(&id).await, 4);
    let u2_a = scope(U2, P_A, ScopeProjectClass::Org);
    let read = world
        .get(&u2_a, &id)
        .await
        .expect("u2 in the record's project");
    assert_eq!(read.content, "c1");
    let u2_b = scope(U2, P_B, ScopeProjectClass::Org);
    assert_eq!(
        world.get(&u2_b, &id).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn the_project_arm_is_pinned_to_scope_project_id_not_the_read_set() {
    let world = World::fresh("memory_db_vis_arm_set").await;
    let id = world.created(&s1(), c1()).await;
    // u2 resolved to P_B, with P_A in its read set: P_A's PROJECT memories are
    // not P_B's members' to read.
    let mut u2 = scope(U2, P_B, ScopeProjectClass::Org);
    u2.project_ids = vec![P_B.into(), P_A.into()];
    assert_eq!(
        world.get(&u2, &id).await.unwrap_err().code(),
        Code::NotFound
    );
    // An ORG record in P_A, through the same read set, is reachable.
    let org = world
        .created(&s1(), with_visibility(c1(), Visibility::Org, ""))
        .await;
    world
        .get(&u2, &org)
        .await
        .expect("an ORG record in the read set");
}

#[tokio::test]
async fn with_the_arm_off_a_project_record_reads_as_owner_only() {
    let world = World::with_arm("memory_db_vis_arm_off", ProjectArm::Off).await;
    let id = world.created(&s1(), c1()).await;
    let u2_a = scope(U2, P_A, ScopeProjectClass::Org);
    assert_eq!(
        world.get(&u2_a, &id).await.unwrap_err().code(),
        Code::NotFound
    );
    world.get(&s1(), &id).await.expect("the owner reads it");
    let listed = world.list(&u2_a, 0, "").await.expect("list");
    assert!(listed.memories.is_empty());
}

#[tokio::test]
async fn a_stored_visibility_of_9_reads_as_private() {
    let world = World::fresh("memory_db_vis_unknown").await;
    let id = world.created(&s1(), c1()).await;
    world.set(&id, "visibility = 9").await;
    let own = world.get(&s1(), &id).await.expect("the owner reads it");
    assert_eq!(own.meta.expect("meta").visibility, 9, "returned as stored");
    let u2_a = scope(U2, P_A, ScopeProjectClass::Org);
    assert_eq!(
        world.get(&u2_a, &id).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn a_private_record_is_not_found_for_another_user_in_the_project() {
    let world = World::fresh("memory_db_vis_private").await;
    let id = world
        .created(&s1(), with_visibility(c1(), Visibility::Private, ""))
        .await;
    let u2_a = scope(U2, P_A, ScopeProjectClass::Org);
    assert_eq!(
        world.get(&u2_a, &id).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn no_migration_updates_visibility() {
    for migration in yadgar_memory_db::schema::migrations()
        .expect("set")
        .pending_after(0)
    {
        let sql = migration
            .sql
            .to_ascii_lowercase()
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            !sql.contains("update memory") && !sql.contains("set visibility"),
            "migration {} updates visibility: memory-db has no heal migration",
            migration.version
        );
    }
}

#[tokio::test]
async fn with_adr_0522_off_the_owner_still_reads_a_project_or_unknown_record_through_the_ladder() {
    // ADR-0522's arm renders nothing when the setting is OFF and locked, so
    // only the ladder's owner rung ("not TEAM, not ORG") can answer the owner.
    let world = World::with_arm("memory_db_vis_ladder_owner", ProjectArm::Off).await;
    let project = world.created(&s1(), c1()).await;
    let unknown = world.created(&s1(), c1()).await;
    world.set(&unknown, "visibility = 9").await;
    let mut owner = s1();
    owner.owner_reads_own_record =
        Some(yadgar_memory_db::pb::yadgar::common::v1::InheritedSetting {
            org_value: yadgar_memory_db::pb::yadgar::common::v1::SettingValue::Off as i32,
            org_locked: true,
            team_override: Default::default(),
        });
    world
        .get(&owner, &project)
        .await
        .expect("the owner's PROJECT record");
    world
        .get(&owner, &unknown)
        .await
        .expect("the owner's visibility-9 record");
}

#[tokio::test]
async fn an_explicit_project_visibility_with_no_project_is_refused() {
    let world = World::fresh("memory_db_vis_project_no_project").await;
    let no_project = scope(U1, "", ScopeProjectClass::Unspecified);
    let status = world
        .create(&no_project, with_visibility(c1(), Visibility::Project, ""))
        .await
        .expect_err("PROJECT with no project");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("visibility"), "{status:?}");
    assert_eq!(world.rows().await, 0);
}

#[tokio::test]
async fn a_project_row_with_no_project_is_not_read_by_another_project_less_caller() {
    // The row the refusal above now prevents, written past the service: a
    // PROJECT row with an empty project_id, the arm on.
    let world = World::fresh("memory_db_vis_project_empty_arm").await;
    let no_project = scope(U1, "", ScopeProjectClass::Unspecified);
    let id = world
        .created(&no_project, with_visibility(c1(), Visibility::Private, ""))
        .await;
    world.set(&id, "visibility = 4").await;
    assert_eq!(world.stored_visibility(&id).await, 4);
    let u2 = scope(U2, "", ScopeProjectClass::Unspecified);
    assert_eq!(
        world.get(&u2, &id).await.unwrap_err().code(),
        Code::NotFound
    );
    assert!(world
        .list(&u2, 0, "")
        .await
        .expect("list")
        .memories
        .is_empty());
    world
        .get(&no_project, &id)
        .await
        .expect("the owner still reads it");
}

/// An empty team id would match a row with an empty `team_id`, so it never
/// reaches the query: since ADR-1921 (proto v21.0.0) the scope is refused,
/// naming the field, and the private row is not read.
#[tokio::test]
async fn a_caller_whose_team_list_holds_an_empty_id_does_not_read_a_private_row() {
    let world = World::fresh("memory_db_vis_empty_team_private").await;
    let id = world
        .created(&s1(), with_visibility(c1(), Visibility::Private, ""))
        .await;
    let mut u2 = scope(U2, P_A, ScopeProjectClass::Org);
    u2.team_ids = vec![String::new()];
    let status = world.get(&u2, &id).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert!(status.message().contains("scope.team_ids"), "{status:?}");
}
