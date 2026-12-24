//! `UpdateMemory` (plan M4): `expect_version` CAS with a field mask, owner
//! only, one refusal text for every reason a row is not written.

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::common::v1::{ScopeProjectClass, Visibility};
use yadgar_memory_db::pb::yadgar::memory::v1::Memory;
use yadgar_memory_db::project_arm::ProjectArm;

fn content(text: &str) -> Memory {
    Memory {
        content: text.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_masked_content_update_bumps_the_version_and_leaves_the_rest() {
    let world = World::fresh("memory_db_update_content").await;
    let id = world
        .created(
            &s1(),
            Memory {
                source_path: Some("a.rs".into()),
                provenance_agent: Some("agent".into()),
                ..c1()
            },
        )
        .await;
    let before = world.get(&s1(), &id).await.expect("before");
    let response = world
        .update(&s1(), &id, 1, content("c2"), &["content"])
        .await
        .expect("update");
    let meta = response.meta.expect("meta");
    assert_eq!(meta.version, 2);
    assert_eq!(meta.id, id);
    assert_eq!(meta.owner_user_id, U1);
    assert_eq!(meta.project_id, P_A);

    let after = world.get(&s1(), &id).await.expect("after");
    assert_eq!(after.content, "c2");
    assert_eq!(after.tags, before.tags);
    assert_eq!(after.source_path, before.source_path);
    assert_eq!(after.provenance_agent, before.provenance_agent);
    assert_eq!(after.heat, before.heat);
    assert_eq!(after.stability, before.stability);
    assert_eq!(after.is_anchor, before.is_anchor);
    let (b, a) = (before.meta.expect("meta"), after.meta.expect("meta"));
    assert_eq!(a.visibility, b.visibility);
    assert_eq!(a.created_at, b.created_at);
    assert_eq!(a.version, 2);
    assert_eq!(Some(a), Some(meta), "the response meta is the stored meta");
}

#[tokio::test]
async fn a_stale_version_is_refused_with_the_missing_id_text() {
    let world = World::fresh("memory_db_update_stale").await;
    let id = world.created(&s1(), c1()).await;
    world
        .update(&s1(), &id, 1, content("c2"), &["content"])
        .await
        .expect("to version 2");
    let status = world
        .update(&s1(), &id, 1, content("c3"), &["content"])
        .await
        .expect_err("version 1 is stale");
    assert_eq!(status.code(), Code::FailedPrecondition);
    let (missing, _) = world.missing_id_refusal(&s1()).await;
    assert_eq!(status.message(), missing);
    assert_eq!(world.get(&s1(), &id).await.expect("get").content, "c2");
}

#[tokio::test]
async fn a_version_past_i64_is_the_cas_refusal_not_an_error() {
    let world = World::fresh("memory_db_update_u64").await;
    let id = world.created(&s1(), c1()).await;
    let status = world
        .update(&s1(), &id, u64::MAX, content("c2"), &["content"])
        .await
        .expect_err("no row is at that version");
    assert_eq!(status.code(), Code::FailedPrecondition);
    let (missing, delete_missing) = world.missing_id_refusal(&s1()).await;
    assert_eq!(status.message(), missing);
    let status = world
        .delete(&s1(), &id, u64::MAX)
        .await
        .expect_err("delete");
    assert_eq!(status.message(), delete_missing);
}

#[tokio::test]
async fn a_masked_optional_left_unset_clears_it() {
    let world = World::fresh("memory_db_update_clear").await;
    let id = world
        .created(
            &s1(),
            Memory {
                source_path: Some("a.rs".into()),
                ..c1()
            },
        )
        .await;
    world
        .update(&s1(), &id, 1, Memory::default(), &["source_path"])
        .await
        .expect("update");
    let after = world.get(&s1(), &id).await.expect("get");
    assert_eq!(after.source_path, None);
    assert_eq!(after.content, "c1", "content was not masked");
}

#[tokio::test]
async fn an_empty_or_forbidden_mask_is_invalid_argument() {
    let world = World::fresh("memory_db_update_mask").await;
    let id = world.created(&s1(), c1()).await;
    let before = world.row_text(&id).await;
    for paths in [
        &[][..],
        &["meta.visibility"][..],
        &["number"][..],
        &["meta.team_id"][..],
        &["meta"][..],
        &["content", "owner_user_id"][..],
        &["Content"][..],
    ] {
        let status = world
            .update(&s1(), &id, 1, content("c2"), paths)
            .await
            .expect_err("refused");
        assert_eq!(
            status.code(),
            Code::InvalidArgument,
            "{paths:?}: {status:?}"
        );
    }
    assert_eq!(world.row_text(&id).await, before, "nothing was written");
}

#[tokio::test]
async fn masked_values_are_checked_before_any_write() {
    let world = World::fresh("memory_db_update_values").await;
    let id = world.created(&s1(), c1()).await;
    let cases: Vec<(Memory, &str, &str)> = vec![
        (content("a\0b"), "content", "memory.content"),
        (
            Memory {
                tags: vec!["a\0".into()],
                ..Default::default()
            },
            "tags",
            "memory.tags",
        ),
        (
            Memory {
                anchor_reason: Some("r".repeat(1025)),
                ..Default::default()
            },
            "anchor_reason",
            "memory.anchor_reason",
        ),
        (
            Memory {
                source_path: Some("s".repeat(1025)),
                ..Default::default()
            },
            "source_path",
            "memory.source_path",
        ),
        (
            Memory {
                provenance_agent: Some("p".repeat(65)),
                ..Default::default()
            },
            "provenance_agent",
            "memory.provenance_agent",
        ),
        (
            Memory {
                valid_until: Some(prost_types::Timestamp {
                    seconds: i64::MAX,
                    nanos: 0,
                }),
                ..Default::default()
            },
            "valid_until",
            "memory.valid_until",
        ),
        (
            Memory {
                heat: f64::NAN,
                ..Default::default()
            },
            "heat",
            "memory.heat",
        ),
        (
            Memory {
                stability: f64::INFINITY,
                ..Default::default()
            },
            "stability",
            "memory.stability",
        ),
    ];
    for (memory, path, field) in cases {
        let status = world
            .update(&s1(), &id, 1, memory, &[path])
            .await
            .expect_err(path);
        assert_eq!(status.code(), Code::InvalidArgument, "{path}: {status:?}");
        assert!(status.message().contains(field), "{path}: {status:?}");
    }
    let status = world
        .update(&s1(), "yadgar:memory:\0", 1, content("c2"), &["content"])
        .await
        .expect_err("NUL id");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        world
            .get(&s1(), &id)
            .await
            .expect("get")
            .meta
            .unwrap()
            .version,
        1
    );
}

#[tokio::test]
async fn an_unmasked_value_is_ignored() {
    let world = World::fresh("memory_db_update_unmasked").await;
    let id = world.created(&s1(), c1()).await;
    world
        .update(
            &s1(),
            &id,
            1,
            Memory {
                content: "c2".into(),
                heat: f64::NAN,
                anchor_reason: Some("r".repeat(2000)),
                ..Default::default()
            },
            &["content"],
        )
        .await
        .expect("only content is read");
    let after = world.get(&s1(), &id).await.expect("get");
    assert_eq!(after.content, "c2");
    assert_eq!(after.heat, 1.0);
    assert_eq!(after.anchor_reason, None);
}

#[tokio::test]
async fn an_anchor_reason_update_reads_back_and_bumps_the_version() {
    let world = World::fresh("memory_db_update_reason").await;
    let id = world
        .created(
            &s1(),
            Memory {
                is_anchor: true,
                anchor_reason: Some("r1".into()),
                ..c1()
            },
        )
        .await;
    world
        .update(
            &s1(),
            &id,
            1,
            Memory {
                anchor_reason: Some("r2".into()),
                ..Default::default()
            },
            &["anchor_reason"],
        )
        .await
        .expect("update");
    let after = world.get(&s1(), &id).await.expect("get");
    assert_eq!(after.anchor_reason.as_deref(), Some("r2"));
    assert!(after.is_anchor);
    assert_eq!(after.meta.expect("meta").version, 2);
}

#[tokio::test]
async fn clearing_is_anchor_clears_the_anchor_reason() {
    let world = World::fresh("memory_db_update_unanchor").await;
    let id = world
        .created(
            &s1(),
            Memory {
                is_anchor: true,
                anchor_reason: Some("r1".into()),
                ..c1()
            },
        )
        .await;
    world
        .update(&s1(), &id, 1, Memory::default(), &["is_anchor"])
        .await
        .expect("update");
    let after = world.get(&s1(), &id).await.expect("get");
    assert!(!after.is_anchor);
    assert_eq!(after.anchor_reason, None);
}

#[tokio::test]
async fn clearing_is_anchor_clears_a_masked_reason_too() {
    let world = World::fresh("memory_db_update_unanchor_reason").await;
    let id = world
        .created(
            &s1(),
            Memory {
                is_anchor: true,
                anchor_reason: Some("r1".into()),
                ..c1()
            },
        )
        .await;
    world
        .update(
            &s1(),
            &id,
            1,
            Memory {
                is_anchor: false,
                anchor_reason: Some("r".into()),
                ..Default::default()
            },
            &["is_anchor", "anchor_reason"],
        )
        .await
        .expect("not refused: the contract says the reason is cleared");
    let after = world.get(&s1(), &id).await.expect("get");
    assert!(!after.is_anchor);
    assert_eq!(after.anchor_reason, None);
    // Both masked with is_anchor true is a plain write of both.
    world
        .update(
            &s1(),
            &id,
            2,
            Memory {
                is_anchor: true,
                anchor_reason: Some("r".into()),
                ..Default::default()
            },
            &["anchor_reason", "is_anchor"],
        )
        .await
        .expect("anchor with a reason");
    let after = world.get(&s1(), &id).await.expect("get");
    assert!(after.is_anchor);
    assert_eq!(after.anchor_reason.as_deref(), Some("r"));
}

#[tokio::test]
async fn an_anchor_reason_without_is_anchor_is_not_refused() {
    let world = World::fresh("memory_db_update_reason_alone").await;
    let id = world.created(&s1(), c1()).await;
    world
        .update(
            &s1(),
            &id,
            1,
            Memory {
                anchor_reason: Some("r3".into()),
                ..Default::default()
            },
            &["anchor_reason"],
        )
        .await
        .expect("not refused");
    let after = world.get(&s1(), &id).await.expect("get");
    assert!(!after.is_anchor);
    assert_eq!(after.anchor_reason.as_deref(), Some("r3"));
}

#[tokio::test]
async fn an_update_keeps_the_stored_visibility_unknown_values_included() {
    let world = World::fresh("memory_db_update_visibility").await;
    let project = world.created(&s1(), c1()).await;
    assert_eq!(
        world.stored_visibility(&project).await,
        Visibility::Project as i16
    );
    let nine = world.created(&s1(), c1()).await;
    world.set(&nine, "visibility = 9").await;

    for id in [&project, &nine] {
        world
            .update(&s1(), id, 1, content("c2"), &["content"])
            .await
            .expect("owner update");
    }
    assert_eq!(
        world.stored_visibility(&project).await,
        Visibility::Project as i16
    );
    assert_eq!(world.stored_visibility(&nine).await, 9);
    // 9 still reads as PRIVATE: the owner reads it, u2 does not.
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    world.get(&s1(), &nine).await.expect("owner");
    assert_eq!(
        world.get(&u2, &nine).await.unwrap_err().code(),
        Code::NotFound
    );
}

#[tokio::test]
async fn heat_through_update_is_a_cas_write_that_bumps_the_version() {
    let world = World::fresh("memory_db_update_heat").await;
    let id = world.created(&s1(), c1()).await;
    world
        .update(
            &s1(),
            &id,
            1,
            Memory {
                heat: 2.5,
                ..Default::default()
            },
            &["heat"],
        )
        .await
        .expect("update");
    let after = world.get(&s1(), &id).await.expect("get");
    assert_eq!(after.heat, 2.5);
    assert_eq!(after.meta.expect("meta").version, 2);
    world
        .update(
            &s1(),
            &id,
            2,
            Memory {
                stability: 0.25,
                ..Default::default()
            },
            &["stability"],
        )
        .await
        .expect("stability");
    assert_eq!(world.get(&s1(), &id).await.expect("get").stability, 0.25);
}

#[tokio::test]
async fn every_mask_path_writes_its_column() {
    let world = World::fresh("memory_db_update_all_paths").await;
    let id = world.created(&s1(), c1()).await;
    let until = prost_types::Timestamp {
        seconds: 4_102_444_800,
        nanos: 123_000,
    };
    world
        .update(
            &s1(),
            &id,
            1,
            Memory {
                content: "c9".into(),
                tags: vec![T2.into()],
                source_path: Some("b.rs".into()),
                provenance_agent: Some("pa".into()),
                is_anchor: true,
                anchor_reason: Some("why".into()),
                valid_until: Some(until),
                heat: 3.0,
                stability: 0.5,
                ..Default::default()
            },
            &[
                "valid_until",
                "tags",
                "stability",
                "source_path",
                "provenance_agent",
                "is_anchor",
                "heat",
                "content",
                "anchor_reason",
            ],
        )
        .await
        .expect("update");
    let after = world.get(&s1(), &id).await.expect("get");
    assert_eq!(after.content, "c9");
    assert_eq!(after.tags, vec![T2.to_string()]);
    assert_eq!(after.source_path.as_deref(), Some("b.rs"));
    assert_eq!(after.provenance_agent.as_deref(), Some("pa"));
    assert!(after.is_anchor);
    assert_eq!(after.anchor_reason.as_deref(), Some("why"));
    assert_eq!(after.valid_until, Some(until));
    assert_eq!(after.heat, 3.0);
    assert_eq!(after.stability, 0.5);
    let meta = after.meta.expect("meta");
    assert_eq!(meta.version, 2);
    let (created, updated) = (meta.created_at.unwrap(), meta.updated_at.unwrap());
    assert!((updated.seconds, updated.nanos) >= (created.seconds, created.nanos));
}

#[tokio::test]
async fn a_private_record_is_not_writable_by_another_user() {
    let world = World::fresh("memory_db_update_private").await;
    let id = world
        .created(&s1(), with_visibility(c1(), Visibility::Private, ""))
        .await;
    let before = world.row_text(&id).await;
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    let status = world
        .update(&u2, &id, 1, content("c2"), &["content"])
        .await
        .expect_err("u2 is not the owner");
    assert_eq!(status.code(), Code::FailedPrecondition);
    let (missing, _) = world.missing_id_refusal(&u2).await;
    assert_eq!(status.message(), missing);
    assert_eq!(world.row_text(&id).await, before);
}

/// The write reach is the owner, whatever reach a read has: u2 READS each of
/// these records and still cannot write one, and the refusal reads as for a
/// missing id.
#[tokio::test]
async fn a_record_another_user_can_read_is_still_not_writable_by_them() {
    let world = World::with_arm("memory_db_update_readable", ProjectArm::On).await;
    let u2 = scope(U2, P_A, ScopeProjectClass::Org);
    let ids = [
        world
            .created(&s1(), with_visibility(c1(), Visibility::Project, ""))
            .await,
        world
            .created(&s1(), with_visibility(c1(), Visibility::Org, ""))
            .await,
        world
            .created(&s1(), with_visibility(c1(), Visibility::Team, "t1"))
            .await,
    ];
    let (missing, delete_missing) = world.missing_id_refusal(&u2).await;
    assert_eq!(missing, delete_missing, "one text for both write RPCs");
    for id in &ids {
        world.get(&u2, id).await.expect("u2 reads it");
        let before = world.row_text(id).await;
        let status = world
            .update(&u2, id, 1, content("c2"), &["content"])
            .await
            .expect_err("u2 is not the owner");
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), missing);
        let status = world.delete(&u2, id, 1).await.expect_err("delete");
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), missing);
        assert_eq!(world.row_text(id).await, before);
    }
}

/// The owner, under another project's scope, does not reach the row: the
/// project axis is `scope.project_id` by equality, never the read set.
#[tokio::test]
async fn the_owner_under_another_project_does_not_reach_the_row() {
    let world = World::fresh("memory_db_update_other_project").await;
    let id = world.created(&s1(), c1()).await;
    let in_b = scope(U1, P_B, ScopeProjectClass::Org);
    let mut read_set = in_b.clone();
    read_set.project_ids = vec![P_B.into(), P_A.into()];
    world
        .get(&read_set, &id)
        .await
        .expect("the read set reaches it");
    for s in [in_b, read_set] {
        let status = world
            .update(&s, &id, 1, content("c2"), &["content"])
            .await
            .expect_err("another project");
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(
            world.delete(&s, &id, 1).await.unwrap_err().code(),
            Code::FailedPrecondition
        );
    }
    assert_eq!(world.get(&s1(), &id).await.expect("get").content, "c1");
}

#[tokio::test]
async fn a_deleted_record_refuses_update_and_delete() {
    let world = World::fresh("memory_db_update_deleted").await;
    let id = world.created(&s1(), c1()).await;
    world.delete(&s1(), &id, 1).await.expect("delete");
    let before = world.row_text(&id).await;
    let (missing, delete_missing) = world.missing_id_refusal(&s1()).await;
    // At the version the tombstone holds (2) and the one before it (1).
    for v in [1, 2] {
        let status = world
            .update(&s1(), &id, v, content("c2"), &["content"])
            .await
            .expect_err("deleted");
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), missing);
        let status = world.delete(&s1(), &id, v).await.expect_err("deleted");
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), delete_missing);
    }
    assert_eq!(world.row_text(&id).await, before);
}

#[tokio::test]
async fn a_request_without_a_memory_or_scope_is_invalid_argument() {
    let world = World::fresh("memory_db_update_shape").await;
    use tonic::Request;
    use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
    use yadgar_memory_db::pb::yadgar::memory::v1::{DeleteMemoryRequest, UpdateMemoryRequest};
    let status = world
        .db
        .update_memory(Request::new(UpdateMemoryRequest {
            scope: Some(s1()),
            id: "yadgar:memory:x".into(),
            expect_version: 1,
            ..Default::default()
        }))
        .await
        .expect_err("no memory");
    assert_eq!(status.code(), Code::InvalidArgument);
    let status = world
        .db
        .delete_memory(Request::new(DeleteMemoryRequest {
            id: "yadgar:memory:x".into(),
            expect_version: 1,
            ..Default::default()
        }))
        .await
        .expect_err("no scope");
    assert_eq!(status.code(), Code::InvalidArgument);
}

/// `updated_at` in microseconds, read past every predicate.
async fn updated_us(world: &World, id: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT (EXTRACT(EPOCH FROM updated_at) * 1000000)::BIGINT FROM memory WHERE id = $1",
    )
    .bind(id)
    .fetch_one(&world.pool)
    .await
    .expect("updated_at")
}

#[tokio::test]
async fn update_and_delete_move_updated_at() {
    let world = World::fresh("memory_db_update_updated_at").await;
    let id = world.created(&s1(), c1()).await;
    let created = updated_us(&world, &id).await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let meta = world
        .update(&s1(), &id, 1, content("c2"), &["content"])
        .await
        .expect("update")
        .meta
        .expect("meta");
    let updated = updated_us(&world, &id).await;
    assert!(updated > created, "update moves updated_at");
    let at = meta.updated_at.expect("updated_at");
    assert_eq!(
        at.seconds * 1_000_000 + i64::from(at.nanos / 1_000),
        updated
    );
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    world.delete(&s1(), &id, 2).await.expect("delete");
    assert!(
        updated_us(&world, &id).await > updated,
        "delete moves updated_at"
    );
}

#[tokio::test]
async fn a_masked_unset_valid_until_writes_null() {
    let world = World::fresh("memory_db_update_valid_until_null").await;
    let future = prost_types::Timestamp {
        seconds: 4_102_444_800,
        nanos: 0,
    };
    let id = world
        .created(
            &s1(),
            Memory {
                valid_until: Some(future),
                ..c1()
            },
        )
        .await;
    assert_eq!(
        world.get(&s1(), &id).await.expect("get").valid_until,
        Some(future)
    );
    world
        .update(&s1(), &id, 1, Memory::default(), &["valid_until"])
        .await
        .expect("update");
    assert_eq!(world.get(&s1(), &id).await.expect("get").valid_until, None);
    let null: bool = sqlx::query_scalar("SELECT valid_until IS NULL FROM memory WHERE id = $1")
        .bind(&id)
        .fetch_one(&world.pool)
        .await
        .expect("valid_until");
    assert!(null);
}

/// The scope widths `CreateMemory` checks, on both writes, before the claim:
/// an oversize `user_id` or `project_id` is INVALID_ARGUMENT naming it, never
/// an engine error.
#[tokio::test]
async fn oversize_scope_strings_are_invalid_argument_on_update_and_delete() {
    let world = World::fresh("memory_db_update_scope_width").await;
    let id = world.created(&s1(), c1()).await;
    let long_user = scope(&"u".repeat(65), P_A, ScopeProjectClass::Org);
    let long_project = scope(U1, &"p".repeat(256), ScopeProjectClass::Org);
    for (s, field) in [
        (long_user, "scope.user_id"),
        (long_project, "scope.project_id"),
    ] {
        for key in ["", "k-width"] {
            let status = world
                .update_keyed(&s, &id, 1, content("c2"), &["content"], key)
                .await
                .expect_err("too wide");
            assert_eq!(status.code(), Code::InvalidArgument, "{field}: {status:?}");
            assert!(status.message().contains(field), "{status:?}");
            let status = world
                .delete_keyed(&s, &id, 1, key)
                .await
                .expect_err("too wide");
            assert_eq!(status.code(), Code::InvalidArgument, "{field}: {status:?}");
            assert!(status.message().contains(field), "{status:?}");
        }
    }
    assert_eq!(world.get(&s1(), &id).await.expect("get").content, "c1");
}
