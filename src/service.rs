//! `MemoryDbService`: the RPC surface and its instrumentation.
//!
//! M2 is the skeleton: every one of the six RPCs is served, recorded, and
//! answered `UNIMPLEMENTED`. M3 implements `CreateMemory` and the three reads
//! (`GetMemory`, `BatchGetMemories`, `ListMemories`); M4 `UpdateMemory` and
//! `DeleteMemory` (`plans/the-memory-module.md`).
//!
//! **RECORDED EVEN THOUGH IT DOES NOTHING.** A call that reaches this module is
//! a call a dashboard must see, and a caller wired before M3 lands is exactly
//! the one worth noticing (D67).

use sqlx::PgPool;
use tonic::{Request, Response, Status};
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService;
use crate::pb::yadgar::memory::v1::*;

/// This service's name, on every telemetry record and on the rotation watcher's
/// gauges. ONE spelling, because a dashboard selects on it.
pub const SERVICE: &str = "memory-db";

pub struct MemoryDb {
    pool: PgPool,
}

impl MemoryDb {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// The pool every RPC will run its one transaction on (D5). Unused by
    /// the M2 stubs.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// Copy the scope fields a record needs, before the request is consumed.
///
/// Empty strings when the scope is absent: telemetry must never be the thing
/// that fails a request (D67).
fn tel_scope(scope: &Option<Scope>) -> yadgar_telemetry::observe::Scope {
    let field = |f: fn(&Scope) -> &String| scope.as_ref().map(f).cloned().unwrap_or_default();
    yadgar_telemetry::observe::Scope {
        request_id: field(|s| &s.request_id),
        instance_id: field(|s| &s.instance_id),
        user_id: field(|s| &s.user_id),
        project_id: field(|s| &s.project_id),
    }
}

/// What a successful call would record. No M2 call succeeds; this is the
/// shape M3 fills in.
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

/// The refusal every S3 RPC answers. It names the RPC, so a caller (and
/// `tests/rpcs.rs`) can tell this module's stub from a server that does not
/// serve `MemoryDbService` at all, which answers `UNIMPLEMENTED` too.
fn not_yet(rpc: &str) -> Status {
    Status::unimplemented(format!(
        "MemoryDbService.{rpc} is not implemented in this memory-db release (M2 skeleton)"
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
        stub("CreateMemory", Kind::Write, &request.get_ref().scope).await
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
        stub("GetMemory", Kind::Read, &request.get_ref().scope).await
    }

    async fn batch_get_memories(
        &self,
        request: Request<BatchGetMemoriesRequest>,
    ) -> Result<Response<BatchGetMemoriesResponse>, Status> {
        stub("BatchGetMemories", Kind::Read, &request.get_ref().scope).await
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
        stub("ListMemories", Kind::Read, &request.get_ref().scope).await
    }
}
