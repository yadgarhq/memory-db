//! `MemoryDbService`: the RPC surface and its instrumentation.
//!
//! One RPC is one transaction (D5), and scope is enforced on every path rather
//! than trusted from the caller. The operations live next door — `read` for the
//! three that answer questions, `write` for `CreateMemory` — because what a
//! handler does HERE is read the caller's deadline, start a `Call`, hand off,
//! and record what came back.
//!
//! `UpdateMemory` and `DeleteMemory` are M4 (`plans/the-memory-module.md`) and
//! answer `UNIMPLEMENTED` naming themselves. **RECORDED EVEN THOUGH THEY DO
//! NOTHING**: a caller wired before M4 lands is exactly the one worth
//! noticing (D67).

use sqlx::PgPool;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService;
use crate::pb::yadgar::memory::v1::*;
use crate::project_arm::ProjectArm;
use crate::sql::tel_scope;

/// This service's name, on every telemetry record and on the rotation watcher's
/// gauges. ONE spelling, because a dashboard selects on it.
pub const SERVICE: &str = "memory-db";

pub struct MemoryDb {
    pub(crate) pool: PgPool,
    /// Whether the PROJECT read arm is on, from the chart (MO17 (a)).
    pub(crate) project_arm: ProjectArm,
}

impl MemoryDb {
    pub fn new(pool: PgPool, project_arm: ProjectArm) -> Self {
        Self { pool, project_arm }
    }

    /// The pool every RPC runs its one transaction on (D5).
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// What every handler records. `rows` is the one field that differs: the row
/// count for a list is the LIST, not one.
fn envelope<T: prost::Message + std::fmt::Debug>(response: &T, rows: u32) -> Outcome {
    Outcome {
        status: "OK",
        payload: format!("{response:?}"),
        encoded_bytes: Some(prost::Message::encoded_len(response) as u64),
        class: Class::Envelope,
        rows,
        ..Default::default()
    }
}

/// The refusal the two M4 RPCs answer. It names the RPC, so a caller (and
/// `tests/rpcs.rs`) can tell this module's stub from a server that does not
/// serve `MemoryDbService` at all, which answers `UNIMPLEMENTED` too.
fn not_yet(rpc: &str) -> Status {
    Status::unimplemented(format!(
        "MemoryDbService.{rpc} is not implemented in this memory-db release (M4)"
    ))
}

/// Start the record, answer the stub refusal, and close the record with it.
async fn stub<T: prost::Message + std::fmt::Debug>(
    rpc: &'static str,
    kind: Kind,
    scope: &Option<Scope>,
) -> Result<Response<T>, Status> {
    let call = Call::start(SERVICE, rpc, kind, tel_scope(scope));
    call.run(
        async move { Err::<T, Status>(not_yet(rpc)) },
        |r| envelope(r, 0),
        status_name,
    )
    .await
    .map(Response::new)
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
        stub("UpdateMemory", Kind::Write, &request.get_ref().scope).await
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
        stub("DeleteMemory", Kind::Write, &request.get_ref().scope).await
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
}
