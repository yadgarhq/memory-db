//! M3 serves `CreateMemory` and the three reads; `UpdateMemory` and
//! `DeleteMemory` answer `UNIMPLEMENTED` until M4.
//!
//! **OVER THE WIRE, AND WITH THE SERVICE'S OWN MESSAGE.** A server that never
//! registered `MemoryDbService` also answers `UNIMPLEMENTED` for every path, so
//! the status alone would pass against a binary that serves nothing. Each stub
//! case therefore also asserts the message the stub writes, which names the
//! RPC. The four served RPCs are sent no scope, so each answers its own
//! refusal before the lazy pool is touched.

use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::Channel;
use tonic::{Code, Request};
use tonic_prost::ProstCodec;

use yadgar_memory_db::boot;
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbServiceServer;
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
        .add_service(MemoryDbServiceServer::new(MemoryDb::new(
            pool,
            ProjectArm::Off,
        )));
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

fn assert_stub(rpc: &str, status: &tonic::Status) {
    assert_eq!(status.code(), Code::Unimplemented, "{rpc}: {status:?}");
    assert!(
        status.message().contains(&format!("MemoryDbService.{rpc}")),
        "{rpc}: the message must come from memory-db's own stub, got {:?}",
        status.message()
    );
}

#[tokio::test]
async fn update_and_delete_answer_unimplemented_and_the_rest_are_served() {
    let channel = serve().await;
    assert_stub(
        "UpdateMemory",
        &call(&channel, "UpdateMemory", UpdateMemoryRequest::default()).await,
    );
    assert_stub(
        "DeleteMemory",
        &call(&channel, "DeleteMemory", DeleteMemoryRequest::default()).await,
    );
    let served = [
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
    ];
    for (rpc, status) in &served {
        assert_eq!(status.code(), Code::InvalidArgument, "{rpc}: {status:?}");
        assert!(status.message().contains("scope"), "{rpc}: {status:?}");
    }
}
