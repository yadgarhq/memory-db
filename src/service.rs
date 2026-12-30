//! `MemoryDbService`: the RPC surface and its instrumentation.
//!
//! One RPC is one transaction (D5), and scope is enforced on every path rather
//! than trusted from the caller. The operations live next door — `read` for the
//! three that answer questions by id or page, `search` for the two-arm search,
//! `write` for the three that change a record, `heat` for `AdjustHeat`,
//! `heat_targets` for `ListHeatTargets`, `embedding` for `ListEmbeddingWork`
//! and `SetEmbedding`, `graph_outbox` for `ListGraphOutbox` and
//! `AckGraphOutbox` —
//! because what a handler does HERE is read the caller's deadline, start a
//! `Call`, hand off, and record what came back.

use sqlx::PgPool;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_lifecycle::serve_tls::caller_common_name;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::pb::yadgar::memory::v1::memory_db_service_server::{
    MemoryDbService, MemoryDbServiceServer,
};
use crate::pb::yadgar::memory::v1::*;
use crate::project_arm::ProjectArm;
use crate::sql::tel_scope;

/// This service's name, on every telemetry record and on the rotation watcher's
/// gauges. ONE spelling, because a dashboard selects on it.
pub const SERVICE: &str = "memory-db";

/// The plan's payload bound: a memory's `content` is at most 4,194,304 bytes
/// (the gRPC message size `write` and the queue sinks meet).
pub const PAYLOAD_BOUND: usize = 4_194_304;

/// Room for one request's other fields (idempotency, scope, meta, tags,
/// source path, provenance agent) beside a content at its bound.
const ENVELOPE: usize = 65_536;

/// The largest request this server decodes: one `CreateMemory` with a content
/// at the payload bound plus its envelope. Tonic's own decode default is 4 MiB,
/// which a content at the bound already passes (#1267). The limit applies to
/// every RPC on the server; the other requests are small.
pub const REQUEST_DECODE_LIMIT: usize = PAYLOAD_BOUND + ENVELOPE;

pub struct MemoryDb {
    pub(crate) pool: PgPool,
    /// Whether the PROJECT read arm is on, from the chart (MO17 (a)).
    pub(crate) project_arm: ProjectArm,
}

impl MemoryDb {
    pub fn new(pool: PgPool, project_arm: ProjectArm) -> Self {
        Self { pool, project_arm }
    }

    /// The gRPC service for this handler: the ONE place the decode limit is
    /// set, so `main` and the tests serve the same thing.
    pub fn into_server(self) -> MemoryDbServiceServer<Self> {
        MemoryDbServiceServer::new(self).max_decoding_message_size(REQUEST_DECODE_LIMIT)
    }

    /// The pool every RPC runs its one transaction on (D5).
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// What every handler records. `rows` is the one field that differs: the row
/// count for a list is the LIST, not one.
pub(crate) fn envelope<T: prost::Message + std::fmt::Debug>(response: &T, rows: u32) -> Outcome {
    Outcome {
        status: "OK",
        payload: format!("{response:?}"),
        encoded_bytes: Some(prost::Message::encoded_len(response) as u64),
        class: Class::Envelope,
        rows,
        ..Default::default()
    }
}

#[tonic::async_trait]
impl MemoryDbService for MemoryDb {
    async fn create_memory(
        &self,
        request: Request<CreateMemoryRequest>,
    ) -> Result<Response<CreateMemoryResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "CreateMemory", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move { self.create(req, deadline).await },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn update_memory(
        &self,
        request: Request<UpdateMemoryRequest>,
    ) -> Result<Response<UpdateMemoryResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "UpdateMemory", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move { self.update(req, deadline).await },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn get_memory(
        &self,
        request: Request<GetMemoryRequest>,
    ) -> Result<Response<GetMemoryResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "GetMemory", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { self.get(req, deadline).await },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn batch_get_memories(
        &self,
        request: Request<BatchGetMemoriesRequest>,
    ) -> Result<Response<BatchGetMemoriesResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "BatchGetMemories",
            Kind::Read,
            tel_scope(&req.scope),
        );
        call.run(
            async move { self.batch_get(req, deadline).await },
            |r| envelope(r, r.memories.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn delete_memory(
        &self,
        request: Request<DeleteMemoryRequest>,
    ) -> Result<Response<DeleteMemoryResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "DeleteMemory", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move { self.delete(req, deadline).await },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn list_memories(
        &self,
        request: Request<ListMemoriesRequest>,
    ) -> Result<Response<ListMemoriesResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "ListMemories", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { self.list(req, deadline).await },
            |r| envelope(r, r.memories.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn search_memories(
        &self,
        request: Request<SearchMemoriesRequest>,
    ) -> Result<Response<SearchMemoriesResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "SearchMemories", Kind::Read, tel_scope(&req.scope));
        call.run(
            async move { self.search(req, deadline).await },
            |r| envelope(r, r.hits.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn adjust_heat(
        &self,
        request: Request<AdjustHeatRequest>,
    ) -> Result<Response<AdjustHeatResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "AdjustHeat", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move { self.adjust_heat_rpc(req, deadline).await },
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    /// The peer's verified common name is read here, before the request is
    /// consumed, and the caller gate decides (MO16 (a), `crate::caller`).
    async fn list_heat_targets(
        &self,
        request: Request<ListHeatTargetsRequest>,
    ) -> Result<Response<ListHeatTargetsResponse>, Status> {
        let caller = caller_common_name(&request);
        self.list_heat_targets_as(caller.as_deref(), request).await
    }

    /// The same gate as `list_heat_targets` (MO16 (a), `crate::embedding`).
    async fn list_embedding_work(
        &self,
        request: Request<ListEmbeddingWorkRequest>,
    ) -> Result<Response<ListEmbeddingWorkResponse>, Status> {
        let caller = caller_common_name(&request);
        self.list_embedding_work_as(caller.as_deref(), request)
            .await
    }

    async fn set_embedding(
        &self,
        request: Request<SetEmbeddingRequest>,
    ) -> Result<Response<SetEmbeddingResponse>, Status> {
        let caller = caller_common_name(&request);
        self.set_embedding_as(caller.as_deref(), request).await
    }

    /// The same gate as `list_heat_targets` (MO16 (a), `crate::graph_outbox`).
    async fn list_graph_outbox(
        &self,
        request: Request<ListGraphOutboxRequest>,
    ) -> Result<Response<ListGraphOutboxResponse>, Status> {
        let caller = caller_common_name(&request);
        self.list_graph_outbox_as(caller.as_deref(), request).await
    }

    async fn ack_graph_outbox(
        &self,
        request: Request<AckGraphOutboxRequest>,
    ) -> Result<Response<AckGraphOutboxResponse>, Status> {
        let caller = caller_common_name(&request);
        self.ack_graph_outbox_as(caller.as_deref(), request).await
    }
}
