//! The per-RPC caller gate on memory-db's cross-owner verbs (MO16 (a)).
//!
//! **mTLS SAYS "ONE OF OURS", NOT "WHICH ONE".** Every module's client leaf
//! verifies against the same internal authority, so verification alone would
//! let the gateway, the heat module or any pod holding a leaf call a verb that
//! reads every owner's rows. The verified leaf's common name is the identity,
//! as iam-db's gate reads it (ADR-0972).
//!
//! **ONLY THE CROSS-OWNER VERBS ARE GATED.** Every other `MemoryDbService`
//! verb enforces reach from the request's `Scope` in its statement. A verb
//! whose `Scope` is telemetry only (MO16) has no reach of its own, so it is
//! admitted from [`MEMORY_CALLER`] alone: `ListHeatTargets` (M26),
//! `ListEmbeddingWork` and `SetEmbedding` (M18), `ListGraphOutbox` and
//! `AckGraphOutbox` (M29).
//!
//! **NO NAME IS A REFUSAL.** `caller_common_name` answers `None` for a
//! cleartext listener, a listener running `clientAuth: "off"` or `optional`
//! with no certificate presented, and a leaf whose subject carries no single
//! common name. Each of those is refused: fail closed.
//!
//! **THE GATE RUNS BEFORE ANY STORE WORK**, right after the `Call` starts. A
//! refused call takes no connection, and its telemetry record still says
//! `PERMISSION_DENIED` (D67). No other memory-db path answers
//! `PERMISSION_DENIED`, so that status on the call record is the gate's
//! signal.

use tonic::Status;

/// The one client-certificate common name memory-db admits on its
/// cross-owner verbs: `memory`'s calling leaf (`memory-client-tls`, issued by
/// `platform`).
///
/// **A CONSTANT, NOT A KNOB**, after iam-db's `IAM_CALLER` (ADR-0972). Which
/// workload may read every owner's rows is a decision MO16 records, not a
/// deployment's choice. Compared EXACTLY: no prefix, no case folding.
pub const MEMORY_CALLER: &str = "memory-caller";

/// Admit `caller`, or refuse it.
///
/// The handler calls this first inside its `Call::run` body, so a refusal is
/// recorded as `PERMISSION_DENIED`. A refusal is logged and returns that
/// status. The message names the one admitted caller and the
/// presented one, because the reader is an operator chasing a misissued leaf.
pub(crate) fn admit(rpc: &str, caller: Option<&str>) -> Result<(), Status> {
    if caller == Some(MEMORY_CALLER) {
        return Ok(());
    }
    let presented = caller.map_or_else(
        || "carries no client-certificate name".to_string(),
        |c| format!("names {c:?}"),
    );
    tracing::warn!(
        rpc,
        caller = caller.unwrap_or("none"),
        "refused a cross-owner verb from a client certificate that is not memory's (MO16)"
    );
    Err(Status::permission_denied(format!(
        "{rpc} admits memory only (MO16): the client certificate must name \
         {MEMORY_CALLER:?}, and this call {presented}"
    )))
}
