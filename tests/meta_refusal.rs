//! The refusals on `CreateMemory`'s input (MQ6 (a), ADR-1621): a `Meta` field
//! memory-db assigns, or a non-zero heat or stability, is `INVALID_ARGUMENT`
//! naming the field, and no row is written.

mod support;

use support::memory::*;
use support::World;
use tonic::Code;
use yadgar_memory_db::pb::yadgar::common::v1::Meta;
use yadgar_memory_db::pb::yadgar::memory::v1::Memory;

async fn refused(world: &World, memory: Memory, field: &str) {
    let status = world.create(&s1(), memory).await.expect_err(field);
    assert_eq!(status.code(), Code::InvalidArgument, "{field}: {status:?}");
    assert!(status.message().contains(field), "{field}: {status:?}");
    assert_eq!(world.rows().await, 0, "{field}: no row exists");
}

#[tokio::test]
async fn a_non_zero_heat_or_stability_is_refused_naming_the_field() {
    let world = World::fresh("memory_db_meta_heat").await;
    refused(&world, Memory { heat: 5.0, ..c1() }, "heat").await;
    refused(
        &world,
        Memory {
            stability: 0.5,
            ..c1()
        },
        "stability",
    )
    .await;
    refused(
        &world,
        Memory {
            heat: f64::NAN,
            ..c1()
        },
        "heat",
    )
    .await;
}

#[tokio::test]
async fn an_assigned_meta_field_is_refused_naming_the_field() {
    let world = World::fresh("memory_db_meta_assigned").await;
    let with = |meta: Meta| Memory {
        meta: Some(meta),
        ..c1()
    };
    refused(
        &world,
        with(Meta {
            owner_user_id: "u9".into(),
            ..Default::default()
        }),
        "owner_user_id",
    )
    .await;
    refused(
        &world,
        with(Meta {
            project_id: "x/y".into(),
            ..Default::default()
        }),
        "project_id",
    )
    .await;
    refused(
        &world,
        with(Meta {
            created_by: "u9".into(),
            ..Default::default()
        }),
        "created_by",
    )
    .await;
    refused(
        &world,
        with(Meta {
            updated_by: "u9".into(),
            ..Default::default()
        }),
        "updated_by",
    )
    .await;
    refused(
        &world,
        with(Meta {
            deleted_at: Some(prost_types::Timestamp::default()),
            ..Default::default()
        }),
        "deleted_at",
    )
    .await;
    // Meta.derived_from has no column (plan gap, #1143): refused as the plan says.
    refused(
        &world,
        with(Meta {
            derived_from: vec!["yadgar:memory:x".into()],
            ..Default::default()
        }),
        "derived_from",
    )
    .await;
}
