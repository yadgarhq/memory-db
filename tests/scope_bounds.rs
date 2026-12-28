//! The Scope bounds that refuse before any database work (yaadgaar 1312, as
//! wiki-db#9 and task-db#223 did).
//!
//! The REAL server runs over a lazy pool that never connects, so every refusal
//! here is proven to happen BEFORE a connection is taken: a request that reached
//! the pool would answer `UNAVAILABLE` or `INTERNAL`, not what these tests pin.

use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request};
use tonic_prost::ProstCodec;

use yadgar_memory_db::pb::yadgar::common::v1::{InheritedSetting, Scope, SettingValue};
use yadgar_memory_db::pb::yadgar::memory::v1::{DeleteMemoryRequest, GetMemoryRequest};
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

fn scope() -> Scope {
    Scope {
        user_id: "yadgar:user:u".into(),
        project_id: "yadgar:project:p".into(),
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

/// One read and one write RPC for a scope.
async fn both(channel: &Channel, s: Scope) -> [(&'static str, tonic::Status); 2] {
    let read = call(
        channel,
        "GetMemory",
        GetMemoryRequest {
            scope: Some(s.clone()),
            id: "x".into(),
        },
    )
    .await;
    let write = call(
        channel,
        "DeleteMemory",
        DeleteMemoryRequest {
            scope: Some(s),
            id: "x".into(),
            ..Default::default()
        },
    )
    .await;
    [("GetMemory", read), ("DeleteMemory", write)]
}

#[tokio::test]
async fn an_over_bound_scope_field_is_refused_before_any_database_work() {
    let channel = serve().await;
    let over: [(&str, Scope); 4] = [
        (
            "scope.team_ids",
            Scope {
                team_ids: vec!["t".into(); 257],
                ..scope()
            },
        ),
        (
            "scope.team_ids",
            Scope {
                team_ids: vec!["t".repeat(97)],
                ..scope()
            },
        ),
        (
            "scope.request_id",
            Scope {
                request_id: "r".repeat(129),
                ..scope()
            },
        ),
        (
            "scope.instance_id",
            Scope {
                instance_id: "i".repeat(129),
                ..scope()
            },
        ),
    ];
    for (field, s) in over {
        for (rpc, status) in both(&channel, s).await {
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
}

/// The widest legal team id: "yadgar:team:" (12) plus a 63-character name is
/// 75, and iam-db's column is 96. A bound of 64 would lock these members out.
/// Counted in code points: 96 two-byte characters pass, 97 do not.
#[tokio::test]
async fn a_real_shape_team_id_and_the_exact_bounds_pass_the_scope_check() {
    let channel = serve().await;
    let real = format!("yadgar:team:a{}", "b".repeat(62));
    assert_eq!(real.chars().count(), 75);
    let fits: [Scope; 5] = [
        Scope {
            team_ids: vec![real],
            ..scope()
        },
        Scope {
            team_ids: vec!["ی".repeat(96); 256],
            ..scope()
        },
        Scope {
            team_ids: vec!["t".repeat(96)],
            ..scope()
        },
        Scope {
            request_id: "r".repeat(128),
            ..scope()
        },
        Scope {
            instance_id: "i".repeat(128),
            ..scope()
        },
    ];
    for s in fits {
        for (rpc, status) in both(&channel, s).await {
            // Past the scope check the handler takes the lazy pool, which
            // cannot connect: anything but INVALID_ARGUMENT proves it passed.
            assert_ne!(status.code(), Code::InvalidArgument, "{rpc}: {status:?}");
        }
    }
}

#[tokio::test]
async fn two_byte_code_points_are_counted_as_code_points_not_bytes() {
    let channel = serve().await;
    let over = Scope {
        team_ids: vec!["ی".repeat(97)],
        ..scope()
    };
    for (rpc, status) in both(&channel, over).await {
        assert_eq!(status.code(), Code::InvalidArgument, "{rpc}: {status:?}");
        assert!(status.message().contains("scope.team_ids"), "{status:?}");
    }
}
