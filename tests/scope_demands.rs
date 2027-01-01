//! Demand what you read (ADR-1921, proto v21.0.0 common/v1 `Scope`; yaadgaar
//! 1521). Every RPC reads `Scope.user_id` (the owner arm, the owner stamp and
//! the idempotency claim key), binds `Scope.team_ids` entries into the TEAM
//! arm and `Scope.project_ids` entries into `project_id IN (...)`. So
//! `scope_of` refuses, with INVALID_ARGUMENT naming the field and before any
//! connection is taken:
//!
//! - an empty `user_id` (every empty-user caller would share one identity);
//! - a `user_id` over 64 code points or a `project_id` over 255 (the columns);
//! - an empty `team_ids` entry;
//! - a `project_ids` entry that is not a project URN, or is over 255.
//!
//! The five system RPCs (`ListHeatTargets`, `ListEmbeddingWork`, `SetEmbedding`, `ListGraphOutbox`, `AckGraphOutbox`) read no Scope field as reach and never call `scope_of` (MO16), so they demand nothing and are not listed here. An empty `project_id` is not refused: the proto states that refusal for task-db alone.
//!
//! The server runs over a lazy pool that never connects, as task-db's
//! `tests/scope_demands.rs` does: a request that reached the pool would answer
//! `UNAVAILABLE` or `INTERNAL`, not what these tests pin.

use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request};
use tonic_prost::ProstCodec;

use yadgar_memory_db::pb::yadgar::common::v1::{InheritedSetting, Scope, SettingValue};
use yadgar_memory_db::pb::yadgar::memory::v1::*;
use yadgar_memory_db::project_arm::ProjectArm;
use yadgar_memory_db::service::MemoryDb;

async fn serve() -> Channel {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(2))
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
        .expect("a lazy pool opens no connection");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let router = Server::builder().add_service(MemoryDb::new(pool, ProjectArm::Off).into_server());
    tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect")
}

async fn call<Req>(channel: &Channel, rpc: &'static str, req: Req) -> tonic::Status
where
    Req: prost::Message + Send + Sync + 'static,
{
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let path = PathAndQuery::from_maybe_shared(format!("/yadgar.memory.v1.MemoryDbService/{rpc}"))
        .expect("path");
    let codec: ProstCodec<Req, ()> = ProstCodec::default();
    grpc.unary(Request::new(req), path, codec)
        .await
        .expect_err(rpc)
}

const PROJECT: &str = "yadgar:project:p";

fn scope() -> Scope {
    Scope {
        user_id: "yadgar:user:u".into(),
        project_id: PROJECT.into(),
        // The read path refuses a scope whose setting states nothing, so a
        // passing scope must state one.
        owner_reads_own_record: Some(InheritedSetting {
            org_value: SettingValue::On as i32,
            org_locked: true,
            team_override: Default::default(),
        }),
        ..Default::default()
    }
}

/// A project URN of exactly `n` code points.
fn urn_of(n: usize) -> String {
    let prefix = "yadgar:project:";
    format!("{prefix}{}", "p".repeat(n - prefix.len()))
}

/// Every RPC that reads a Scope, each carrying `s`.
async fn every_rpc(channel: &Channel, s: &Scope) -> Vec<(&'static str, tonic::Status)> {
    let some = || Some(s.clone());
    vec![
        (
            "CreateMemory",
            call(
                channel,
                "CreateMemory",
                CreateMemoryRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "UpdateMemory",
            call(
                channel,
                "UpdateMemory",
                UpdateMemoryRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "GetMemory",
            call(
                channel,
                "GetMemory",
                GetMemoryRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "BatchGetMemories",
            call(
                channel,
                "BatchGetMemories",
                // An empty id list answers OK before the scope is read.
                BatchGetMemoriesRequest {
                    scope: some(),
                    ids: vec!["x".into()],
                },
            )
            .await,
        ),
        (
            "DeleteMemory",
            call(
                channel,
                "DeleteMemory",
                DeleteMemoryRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "ListMemories",
            call(
                channel,
                "ListMemories",
                ListMemoriesRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "SearchMemories",
            call(
                channel,
                "SearchMemories",
                SearchMemoriesRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "AdjustHeat",
            call(
                channel,
                "AdjustHeat",
                AdjustHeatRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
    ]
}

async fn refused_on_every_rpc(channel: &Channel, field: &str, s: Scope) {
    let answers = every_rpc(channel, &s).await;
    assert_eq!(answers.len(), 8);
    for (rpc, status) in answers {
        assert_eq!(
            status.code(),
            Code::InvalidArgument,
            "{rpc} {field}: {status:?}"
        );
        assert!(
            status.message().contains(field),
            "{rpc} {field}: {status:?}"
        );
    }
}

/// Past the scope check, `CreateMemory` stops on its own request or takes the lazy
/// pool: no answer names a Scope field, which proves the scope passed.
async fn passes_the_scope_check(channel: &Channel, s: Scope) {
    for (rpc, status) in every_rpc(channel, &s).await {
        assert!(
            !status.message().contains("scope."),
            "{rpc} {s:?}: {status:?}"
        );
    }
}

#[tokio::test]
async fn an_empty_user_id_is_refused_on_every_rpc_before_any_database_work() {
    let channel = serve().await;
    let s = Scope {
        user_id: String::new(),
        ..scope()
    };
    refused_on_every_rpc(&channel, "scope.user_id", s).await;
}

#[tokio::test]
async fn a_user_id_over_64_code_points_is_refused_on_every_rpc() {
    let channel = serve().await;
    let s = Scope {
        user_id: "u".repeat(65),
        ..scope()
    };
    refused_on_every_rpc(&channel, "scope.user_id", s).await;
}

#[tokio::test]
async fn a_project_id_over_255_code_points_is_refused_on_every_rpc() {
    let channel = serve().await;
    let s = Scope {
        project_id: urn_of(256),
        ..scope()
    };
    refused_on_every_rpc(&channel, "scope.project_id", s).await;
}

#[tokio::test]
async fn an_empty_team_ids_entry_is_refused_on_every_rpc() {
    let channel = serve().await;
    let s = Scope {
        team_ids: vec!["yadgar:team:t".into(), String::new()],
        ..scope()
    };
    refused_on_every_rpc(&channel, "scope.team_ids", s).await;
}

#[tokio::test]
async fn a_project_ids_entry_that_is_not_a_project_id_is_refused_on_every_rpc() {
    let channel = serve().await;
    for bad in ["yadgarhq/docs", "", "yadgar:team:t", "Yadgar:project:q"] {
        let s = Scope {
            project_ids: vec![PROJECT.into(), bad.into()],
            ..scope()
        };
        refused_on_every_rpc(&channel, "scope.project_ids", s).await;
    }
}

#[tokio::test]
async fn a_project_ids_entry_over_255_code_points_is_refused_on_every_rpc() {
    let channel = serve().await;
    let s = Scope {
        project_ids: vec![PROJECT.into(), urn_of(256)],
        ..scope()
    };
    refused_on_every_rpc(&channel, "scope.project_ids", s).await;
}

/// Each bound is inclusive and counts code points, never bytes: 64 two-byte
/// characters in `user_id` and 255 code points in `project_id` and in a
/// `project_ids` entry pass, as do real team and project ids and an empty
/// `project_id` (the proto refuses an empty one only in task-db).
#[tokio::test]
async fn the_exact_bounds_and_real_shapes_pass_the_scope_check() {
    let channel = serve().await;
    let wide = urn_of(255);
    let fits = [
        Scope {
            user_id: "ی".repeat(64),
            ..scope()
        },
        Scope {
            project_id: wide.clone(),
            ..scope()
        },
        Scope {
            project_id: String::new(),
            ..scope()
        },
        Scope {
            project_ids: vec![PROJECT.into(), wide],
            ..scope()
        },
        Scope {
            project_ids: vec![
                PROJECT.into(),
                "yadgar:project:0192f3a4-5b6c-7d8e-9f01-23456789abc1".into(),
            ],
            team_ids: vec!["yadgar:team:t".into()],
            ..scope()
        },
    ];
    for s in fits {
        passes_the_scope_check(&channel, s).await;
    }
}
