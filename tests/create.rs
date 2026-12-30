//! `CreateMemory`: what memory-db assigns, what it stores, and the team rule
//! (plan M3; `memory.proto` `CreateMemoryRequest`).

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::common::v1::{Meta, Visibility};
use yadgar_memory_db::pb::yadgar::memory::v1::Memory;

#[tokio::test]
async fn a_create_under_s1_assigns_the_envelope_and_stores_project() {
    let world = World::fresh("memory_db_create_envelope").await;
    let meta = world
        .create(&s1(), c1())
        .await
        .expect("create")
        .meta
        .expect("meta");
    assert_memory_id(&meta.id);
    assert_eq!(meta.version, 1);
    assert_eq!(meta.project_id, P_A);
    assert_eq!(meta.owner_user_id, U1);
    assert_eq!(meta.created_by, U1);
    assert_eq!(
        meta.visibility,
        Visibility::Project as i32,
        "ADR-1672, ADR-1818: class ORG"
    );
    assert_eq!(world.stored_visibility(&meta.id).await, 4);
}

#[tokio::test]
async fn get_returns_the_content_tags_in_order_and_the_assigned_heat_and_stability() {
    let world = World::fresh("memory_db_create_readback").await;
    let id = world.created(&s1(), c1()).await;
    let m = world.get(&s1(), &id).await.expect("get");
    assert_eq!(m.content, "c1");
    assert_eq!(m.tags, vec![T1.to_string(), T2.to_string()]);
    assert_eq!(m.heat, 1.0);
    assert_eq!(m.stability, 0.0);
}

#[tokio::test]
async fn meta_id_and_version_on_input_are_ignored() {
    let world = World::fresh("memory_db_create_ignored").await;
    let memory = Memory {
        meta: Some(Meta {
            id: "yadgar:memory:x".into(),
            version: 9,
            ..Default::default()
        }),
        ..c1()
    };
    let meta = world
        .create(&s1(), memory)
        .await
        .expect("create")
        .meta
        .expect("meta");
    assert_memory_id(&meta.id);
    assert_eq!(meta.version, 1);
    let stored = world
        .get(&s1(), &meta.id)
        .await
        .expect("get")
        .meta
        .expect("meta");
    assert_eq!(stored.id, meta.id);
    assert_eq!(stored.version, 1);
    // UUIDv7: the version nibble is 7.
    assert_eq!(&meta.id["yadgar:memory:".len() + 14..][..1], "7");
}

#[tokio::test]
async fn derived_from_is_stored_in_order_and_read_back_by_get() {
    let world = World::fresh("memory_db_create_derived_from").await;
    let lineage = vec![
        "yadgar:memory:b".to_string(),
        "yadgar:memory:a".to_string(),
        "yadgar:wiki:c".to_string(),
    ];
    let memory = Memory {
        meta: Some(Meta {
            derived_from: lineage.clone(),
            ..Default::default()
        }),
        ..c1()
    };
    let meta = world
        .create(&s1(), memory)
        .await
        .expect("a non-empty derived_from is stored, not refused")
        .meta
        .expect("meta");
    assert_eq!(meta.derived_from, lineage, "CreateMemory answers it");
    let stored = world
        .get(&s1(), &meta.id)
        .await
        .expect("get")
        .meta
        .expect("meta");
    assert_eq!(
        stored.derived_from, lineage,
        "GetMemory returns it, in order"
    );
}

#[tokio::test]
async fn derived_from_is_empty_when_the_create_names_none() {
    let world = World::fresh("memory_db_create_derived_from_empty").await;
    let meta = world
        .create(&s1(), c1())
        .await
        .expect("create")
        .meta
        .expect("meta");
    assert!(meta.derived_from.is_empty());
    let stored = world
        .get(&s1(), &meta.id)
        .await
        .expect("get")
        .meta
        .expect("meta");
    assert!(stored.derived_from.is_empty());
}

#[tokio::test]
async fn an_update_keeps_derived_from_and_answers_it() {
    let world = World::fresh("memory_db_update_derived_from").await;
    let lineage = vec!["yadgar:memory:a".to_string()];
    let memory = Memory {
        meta: Some(Meta {
            derived_from: lineage.clone(),
            ..Default::default()
        }),
        ..c1()
    };
    let id = world.created(&s1(), memory).await;
    let updated = world
        .update(
            &s1(),
            &id,
            1,
            Memory {
                content: "c2".into(),
                ..Default::default()
            },
            &["content"],
        )
        .await
        .expect("update")
        .meta
        .expect("meta");
    assert_eq!(updated.derived_from, lineage);
    let stored = world
        .get(&s1(), &id)
        .await
        .expect("get")
        .meta
        .expect("meta");
    assert_eq!(stored.derived_from, lineage);
}

#[tokio::test]
async fn a_derived_from_entry_with_a_nul_is_refused() {
    let world = World::fresh("memory_db_create_derived_from_nul").await;
    let memory = Memory {
        meta: Some(Meta {
            derived_from: vec!["a\u{0}b".into()],
            ..Default::default()
        }),
        ..c1()
    };
    let status = world.create(&s1(), memory).await.expect_err("NUL");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("derived_from"), "{status:?}");
    assert_eq!(world.rows().await, 0);
}

#[tokio::test]
async fn an_anchor_and_its_reason_read_back() {
    let world = World::fresh("memory_db_create_anchor").await;
    let memory = Memory {
        is_anchor: true,
        anchor_reason: Some("keeps the build green".into()),
        ..c1()
    };
    let id = world.created(&s1(), memory).await;
    let m = world.get(&s1(), &id).await.expect("get");
    assert!(m.is_anchor);
    assert_eq!(m.anchor_reason.as_deref(), Some("keeps the build green"));
}

#[tokio::test]
async fn an_anchor_reason_of_1025_bytes_is_refused_and_1024_is_stored() {
    let world = World::fresh("memory_db_create_anchor_bound").await;
    let over = Memory {
        is_anchor: true,
        anchor_reason: Some("r".repeat(1025)),
        ..c1()
    };
    let status = world.create(&s1(), over).await.expect_err("1,025 bytes");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert!(status.message().contains("anchor_reason"), "{status:?}");
    // Bytes, not characters: 342 three-byte characters are 1,026 bytes.
    let wide = Memory {
        anchor_reason: Some("€".repeat(342)),
        ..c1()
    };
    assert_eq!(
        world.create(&s1(), wide).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(world.rows().await, 0);
    let at = Memory {
        anchor_reason: Some("r".repeat(1024)),
        ..c1()
    };
    world
        .create(&s1(), at)
        .await
        .expect("1,024 bytes is allowed");
}

#[tokio::test]
async fn team_visibility_stores_the_team_and_refuses_a_foreign_or_empty_team() {
    let world = World::fresh("memory_db_create_team").await;
    let id = world
        .created(&s1(), with_visibility(c1(), Visibility::Team, "t1"))
        .await;
    let meta = world
        .get(&s1(), &id)
        .await
        .expect("get")
        .meta
        .expect("meta");
    assert_eq!(meta.visibility, Visibility::Team as i32);
    assert_eq!(meta.team_id, "t1");

    let foreign = world
        .create(&s1(), with_visibility(c1(), Visibility::Team, "t9"))
        .await
        .expect_err("t9 is not the caller's team");
    assert_eq!(foreign.code(), Code::InvalidArgument);
    assert!(foreign.message().contains("t9"), "{foreign:?}");

    let empty = world
        .create(&s1(), with_visibility(c1(), Visibility::Team, ""))
        .await
        .expect_err("TEAM with no team");
    assert_eq!(empty.code(), Code::InvalidArgument);
    // Still refused when the caller's team list itself holds an empty id.
    let mut odd = s1();
    odd.team_ids.push(String::new());
    let empty = world
        .create(&odd, with_visibility(c1(), Visibility::Team, ""))
        .await
        .expect_err("TEAM with no team, whatever the scope lists");
    assert_eq!(empty.code(), Code::InvalidArgument);
    assert_eq!(world.rows().await, 1);
}

#[tokio::test]
async fn a_team_id_beside_private_project_or_org_is_refused() {
    let world = World::fresh("memory_db_create_team_rule").await;
    for v in [Visibility::Org, Visibility::Project, Visibility::Private] {
        let status = world
            .create(&s1(), with_visibility(c1(), v, "t1"))
            .await
            .expect_err("a team beside a non-TEAM visibility");
        assert_eq!(status.code(), Code::InvalidArgument, "{v:?}");
    }
    // Unset visibility resolves to PROJECT under S1, so a team id is refused too.
    let unset = Memory {
        meta: Some(Meta {
            team_id: "t1".into(),
            ..Default::default()
        }),
        ..c1()
    };
    assert_eq!(
        world.create(&s1(), unset).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(world.rows().await, 0);
}

#[tokio::test]
async fn an_explicit_visibility_outside_the_enum_is_refused() {
    let world = World::fresh("memory_db_create_visibility_9").await;
    let memory = Memory {
        meta: Some(Meta {
            visibility: 9,
            ..Default::default()
        }),
        ..c1()
    };
    let status = world
        .create(&s1(), memory)
        .await
        .expect_err("9 is no Visibility");
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(world.rows().await, 0);
}

#[tokio::test]
async fn a_nul_byte_in_any_text_field_is_invalid_argument_before_the_insert() {
    let world = World::fresh("memory_db_create_nul").await;
    let cases: Vec<(&str, Memory)> = vec![
        (
            "content",
            Memory {
                content: "a\0b".into(),
                ..c1()
            },
        ),
        (
            "tags",
            Memory {
                tags: vec!["t\0".into()],
                ..c1()
            },
        ),
        (
            "source_path",
            Memory {
                source_path: Some("/a\0".into()),
                ..c1()
            },
        ),
        (
            "provenance_agent",
            Memory {
                provenance_agent: Some("a\0".into()),
                ..c1()
            },
        ),
        (
            "anchor_reason",
            Memory {
                anchor_reason: Some("r\0".into()),
                ..c1()
            },
        ),
        ("team_id", with_visibility(c1(), Visibility::Team, "t\0")),
    ];
    for (field, memory) in cases {
        let status = world.create(&s1(), memory).await.expect_err(field);
        assert_eq!(status.code(), Code::InvalidArgument, "{field}: {status:?}");
        assert!(status.message().contains(field), "{field}: {status:?}");
    }
    let mut nul_user = s1();
    nul_user.user_id = "u\0".into();
    assert_eq!(
        world.create(&nul_user, c1()).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    let key = world
        .create_keyed(&s1(), c1(), "k\0")
        .await
        .expect_err("NUL in the key");
    assert_eq!(key.code(), Code::InvalidArgument);
    assert_eq!(world.rows().await, 0);
}

#[tokio::test]
async fn an_over_wide_column_value_is_invalid_argument_not_internal() {
    let world = World::fresh("memory_db_create_widths").await;
    let cases: Vec<Memory> = vec![
        Memory {
            source_path: Some("p".repeat(1025)),
            ..c1()
        },
        Memory {
            provenance_agent: Some("a".repeat(65)),
            ..c1()
        },
    ];
    for memory in cases {
        assert_eq!(
            world.create(&s1(), memory).await.unwrap_err().code(),
            Code::InvalidArgument
        );
    }
    // Exactly at each width is stored.
    let at = Memory {
        source_path: Some("p".repeat(1024)),
        provenance_agent: Some("a".repeat(64)),
        ..c1()
    };
    world.create(&s1(), at).await.expect("at the widths");
    assert_eq!(world.rows().await, 1);
    let mut long_user = s1();
    long_user.user_id = "u".repeat(65);
    assert_eq!(
        world.create(&long_user, c1()).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(world.rows().await, 1);
}

#[tokio::test]
async fn valid_until_is_stored_to_the_microsecond() {
    let world = World::fresh("memory_db_create_valid_until").await;
    let until = prost_types::Timestamp {
        seconds: 4_102_444_800,
        nanos: 123_456_789,
    };
    let memory = Memory {
        valid_until: Some(until),
        ..c1()
    };
    let id = world.created(&s1(), memory).await;
    let m = world.get(&s1(), &id).await.expect("get");
    assert_eq!(
        m.valid_until,
        Some(prost_types::Timestamp {
            seconds: 4_102_444_800,
            nanos: 123_456_000
        })
    );
    let bad = Memory {
        valid_until: Some(prost_types::Timestamp {
            seconds: 0,
            nanos: -1,
        }),
        ..c1()
    };
    assert_eq!(
        world.create(&s1(), bad).await.unwrap_err().code(),
        Code::InvalidArgument
    );
}

#[tokio::test]
async fn a_create_with_no_memory_or_no_scope_is_invalid_argument() {
    let world = World::fresh("memory_db_create_missing").await;
    use tonic::Request;
    use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
    use yadgar_memory_db::pb::yadgar::memory::v1::CreateMemoryRequest;
    let no_memory = world
        .db
        .create_memory(Request::new(CreateMemoryRequest {
            scope: Some(s1()),
            ..Default::default()
        }))
        .await
        .expect_err("no memory");
    assert_eq!(no_memory.code(), Code::InvalidArgument);
    let no_scope = world
        .db
        .create_memory(Request::new(CreateMemoryRequest {
            memory: Some(c1()),
            ..Default::default()
        }))
        .await
        .expect_err("no scope");
    assert_eq!(no_scope.code(), Code::InvalidArgument);
}
