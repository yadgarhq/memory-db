//! M4 serves all six RPCs of `MemoryDbService`.
//!
//! **OVER THE WIRE, AND WITH THE SERVICE'S OWN MESSAGE.** A server that never
//! registered `MemoryDbService` answers `UNIMPLEMENTED` for every path, so
//! each RPC is sent no scope and must answer memory-db's own scope refusal,
//! before the lazy pool is touched.

use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;
use tonic::{Code, Request};
use tonic_prost::ProstCodec;

use yadgar_memory_db::boot;
use yadgar_memory_db::pb::yadgar::memory::v1::*;
use yadgar_memory_db::project_arm::ProjectArm;
use yadgar_memory_db::service::MemoryDb;

const LIMIT_VARS: [(&str, &str); 5] = [
    ("LISTEN_MAX_CONCURRENT_STREAMS", "256"),
    ("LISTEN_KEEPALIVE_INTERVAL_SECS", "30"),
    ("LISTEN_KEEPALIVE_TIMEOUT_SECS", "10"),
    ("LISTEN_MAX_HEADER_LIST_BYTES", "16384"),
    ("LISTEN_MAX_CONNECTION_AGE_SECS", "1800"),
];

/// The server `main` builds, cleartext, on an ephemeral loopback port.
async fn serve() -> Channel {
    let limits = boot::limits(|key| {
        LIMIT_VARS
            .iter()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| (*value).to_string())
    })
    .expect("limits");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@127.0.0.1:1/unused")
        .expect("a lazy pool opens no connection");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let router = boot::server(None, &limits)
        .expect("cleartext server")
        .add_service(MemoryDb::new(pool, ProjectArm::Off).into_server());
    tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    tokio::time::timeout(
        Duration::from_secs(10),
        Channel::from_shared(format!("http://127.0.0.1:{port}"))
            .expect("uri")
            .connect(),
    )
    .await
    .expect("connect in time")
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

#[tokio::test]
async fn every_rpc_is_served() {
    let channel = serve().await;
    let served = [
        (
            "UpdateMemory",
            call(&channel, "UpdateMemory", UpdateMemoryRequest::default()).await,
        ),
        (
            "DeleteMemory",
            call(&channel, "DeleteMemory", DeleteMemoryRequest::default()).await,
        ),
        (
            "CreateMemory",
            call(&channel, "CreateMemory", CreateMemoryRequest::default()).await,
        ),
        (
            "GetMemory",
            call(&channel, "GetMemory", GetMemoryRequest::default()).await,
        ),
        (
            "BatchGetMemories",
            call(
                &channel,
                "BatchGetMemories",
                BatchGetMemoriesRequest::default(),
            )
            .await,
        ),
        (
            "ListMemories",
            call(&channel, "ListMemories", ListMemoriesRequest::default()).await,
        ),
        // M14.
        (
            "AdjustHeat",
            call(&channel, "AdjustHeat", AdjustHeatRequest::default()).await,
        ),
    ];
    for (rpc, status) in &served {
        assert_eq!(status.code(), Code::InvalidArgument, "{rpc}: {status:?}");
        assert!(status.message().contains("scope"), "{rpc}: {status:?}");
    }
}

/// M29's two verbs are served, and the cleartext listener presents no client
/// certificate, so each answers the caller gate's refusal (MO16 (a)), not
/// `UNIMPLEMENTED`, before the lazy pool is touched.
#[tokio::test]
async fn the_graph_outbox_verbs_are_served_behind_the_gate() {
    let channel = serve().await;
    for (rpc, status) in [
        (
            "ListGraphOutbox",
            call(
                &channel,
                "ListGraphOutbox",
                ListGraphOutboxRequest::default(),
            )
            .await,
        ),
        (
            "AckGraphOutbox",
            call(&channel, "AckGraphOutbox", AckGraphOutboxRequest::default()).await,
        ),
    ] {
        assert_eq!(status.code(), Code::PermissionDenied, "{rpc}: {status:?}");
        assert!(status.message().contains(rpc), "{rpc}: {status:?}");
    }
}
