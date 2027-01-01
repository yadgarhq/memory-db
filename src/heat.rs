//! `AdjustHeat` (plan M14, ADR-1637 MQ3 (b), ADR-1834): `heat = heat * decay
//! + delta` on one row, in one atomic statement.
//!
//! **HEAT ONLY.** `version`, `updated_at` and `updated_by` do not change
//! (`Memory.heat`, `AdjustHeatRequest`). This is the stated exception to D8's
//! compare-and-set: an `UpdateMemory` at the version it read still matches
//! after any number of adjustments. `UpdateMemory(mask heat)` is untouched
//! and still adds 1 to `version`.
//!
//! **WRITE REACH IS THE OWNER**, the predicate `UpdateMemory` and
//! `DeleteMemory` use, without the version:
//!
//! ```text
//! id = $id AND owner_user_id = $user AND project_id = $scope.project_id AND <LIVE>
//! ```
//!
//! A miss, whatever the reason (missing, deleted, expired, another owner,
//! another project), answers NOT_FOUND with [`NOT_FOUND_TEXT`].
//!
//! **ONE STATEMENT, NO PRE-READ.** At READ COMMITTED a second `UPDATE` of the
//! same row waits for the first one's lock and then evaluates `heat` against
//! the committed row, so concurrent adjustments all apply and none is lost.
//!
//! **REFUSALS, IN THE ORDER THIS CODE CHECKS THEM.** This is not the order
//! in which `AdjustHeatRequest`'s comment lists them. The input checks need
//! no row, so they come before reach. The proto's "Precedence: reach first"
//! ranks reach above the seeded refusal and the result check only.
//!
//! 1. Input checks, before a connection is taken: scope, id, key, then
//!    `decay` outside [0, 1] or NaN, then a non-finite `delta`. All
//!    INVALID_ARGUMENT, whether or not the row exists.
//! 2. Inside the transaction, after the D9 claim: reach (NOT_FOUND), then a
//!    non-finite result (INVALID_ARGUMENT). `WHERE` is evaluated before `SET`,
//!    so reach comes before the result. PostgreSQL refuses to produce an
//!    infinity from finite float8 operands with SQLSTATE `22003`; that error
//!    is mapped to INVALID_ARGUMENT and the transaction rolls back, claim
//!    included, so nothing is stored. A heat that is already NaN or an
//!    infinity (written past the service) yields a non-finite result with no
//!    error, and the `RETURNING` value is checked for that.
//!
//! The seeded-memory refusal (FAILED_PRECONDITION, ADR-1708) is not here:
//! memory-db stores no origin yet, and seeds SD-M2 adds it to this file.
//! heat has no clamp at 0: a negative result is stored.
//!
//! **UNDERFLOW.** PostgreSQL's float8 multiply also raises `22003` when a
//! product of two non-zero operands rounds to 0. IEEE 754 answers 0 there,
//! and so does this statement: [`underflow_floor`] computes, for the given
//! `decay`, the smallest `|heat|` whose product is not 0, and a smaller heat
//! multiplies to 0 in `CASE` without reaching the multiply. The stored value
//! is IEEE's, except that a negative zero is stored as positive zero.
//!
//! **IDEMPOTENCY** (D9): the key covers `id`, `decay` and `delta`. An empty
//! key records no claim (`idem::pg::claim`), as the proto states; memory, not
//! memory-db, refuses an empty key (ADR-1834). The claim and the update share
//! one transaction under `retrying` (ADR-1616), so a rolled-back attempt
//! leaves no claim behind.

use prost::Message as _;
use sqlx::{Postgres, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_store::idem::{self, Claim, ClaimTable, Claimed};

use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::memory::v1::{AdjustHeatRequest, AdjustHeatResponse};
use crate::service::MemoryDb;
use crate::sql::{engine, no_nul, retrying, scope_of, Builder, Failure, LIVE};
use crate::txn;
use crate::write::{claim_failure, idem_failure, validate, CLAIMS};

/// The `rpc` the claim records; a key used for another RPC is refused.
pub const ADJUST_HEAT: &str = "AdjustHeat";

/// The one NOT_FOUND text for every row `AdjustHeat` cannot reach.
pub const NOT_FOUND_TEXT: &str = "no such memory in this scope, or a memory this caller may not \
     adjust. Retrying will fail identically.";

/// What a result that is not a finite number answers.
pub const NOT_FINITE_TEXT: &str =
    "heat * decay + delta is not a finite number for this memory; nothing was stored";

/// SQLSTATE `numeric_value_out_of_range`: a float8 overflow or underflow.
const OUT_OF_RANGE: &str = "22003";

/// `decay` in [0, 1]; NaN is refused, because no comparison holds for it.
pub fn check_decay(decay: f64) -> Result<(), Status> {
    if (0.0..=1.0).contains(&decay) {
        Ok(())
    } else {
        Err(Status::invalid_argument(format!(
            "decay is {decay}; it must be in [0, 1]"
        )))
    }
}

/// `delta` finite; it may be negative.
pub fn check_delta(delta: f64) -> Result<(), Status> {
    if delta.is_finite() {
        Ok(())
    } else {
        Err(Status::invalid_argument(format!(
            "delta is {delta}; it must be a finite number"
        )))
    }
}

/// The smallest positive `h` for which `h * decay` is not 0, for `decay` in
/// [0, 1]. A `|heat|` below it multiplies to 0 under IEEE 754 (round to
/// nearest, ties to even). For `decay` 0 it is 0: PostgreSQL raises no
/// underflow when an operand is 0, so no heat needs the guard.
///
/// A binary search over the bit patterns of positive doubles, which order as
/// their values do; the product is monotonic in `h`, so the first non-zero
/// product is well defined. `1.0 * decay` is `decay`, not 0, so the search
/// has an upper bound.
pub fn underflow_floor(decay: f64) -> f64 {
    if decay == 0.0 {
        return 0.0;
    }
    let (mut zero, mut nonzero) = (0u64, 1.0f64.to_bits());
    while nonzero - zero > 1 {
        let mid = zero + (nonzero - zero) / 2;
        if f64::from_bits(mid) * decay == 0.0 {
            zero = mid;
        } else {
            nonzero = mid;
        }
    }
    f64::from_bits(nonzero)
}

/// D9's fingerprint input: `id`, `decay` and `delta`, tagged and
/// length-prefixed as `write::payload` encodes, the doubles by their bits.
pub fn payload(id: &str, decay: f64, delta: f64) -> Vec<u8> {
    let mut out = Vec::new();
    out.push(1);
    out.extend_from_slice(&(id.len() as u64).to_le_bytes());
    out.extend_from_slice(id.as_bytes());
    out.push(2);
    out.extend_from_slice(&decay.to_bits().to_le_bytes());
    out.push(3);
    out.extend_from_slice(&delta.to_bits().to_le_bytes());
    out
}

/// What the attempt needs, checked before a connection is taken.
struct Adjust<'a> {
    scope: &'a Scope,
    id: &'a str,
    decay: f64,
    delta: f64,
    floor: f64,
    claim: Claim<'a>,
    payload: Vec<u8>,
}

impl MemoryDb {
    pub(crate) async fn adjust_heat_rpc(
        &self,
        req: AdjustHeatRequest,
        deadline: Deadline,
    ) -> Result<AdjustHeatResponse, Status> {
        let scope = scope_of(&req.scope)?;
        validate::scope_widths(scope)?;
        no_nul("id", &req.id)?;
        let key = validate::key(req.idempotency.as_ref())?;
        check_decay(req.decay)?;
        check_delta(req.delta)?;
        let adjust = Adjust {
            scope,
            id: &req.id,
            decay: req.decay,
            delta: req.delta,
            floor: underflow_floor(req.decay),
            claim: Claim {
                project_id: &scope.project_id,
                user_id: &scope.user_id,
                key,
                rpc: ADJUST_HEAT,
                caller: None,
            },
            payload: payload(&req.id, req.decay, req.delta),
        };
        retrying(deadline, || self.adjust_once(&adjust, deadline)).await
    }

    async fn adjust_once(
        &self,
        adjust: &Adjust<'_>,
        deadline: Deadline,
    ) -> Result<AdjustHeatResponse, Failure> {
        let table = ClaimTable::new(CLAIMS).map_err(idem_failure)?;
        let mut held = txn::acquire(&self.pool, deadline).await?;
        let ceiling = held.ceiling();
        let mut tx = held.begin_write(deadline).await?;
        // THE CLAIM COMES FIRST, so a replay answers the stored heat rather
        // than moving heat a second time.
        // `claim_within`: a replay's two lock waits end by the deadline.
        match idem::pg::claim_within(&mut tx, &table, &adjust.claim, &adjust.payload, || {
            deadline.bound(ceiling)
        })
        .await
        .map_err(claim_failure)?
        {
            Claimed::Fresh => {}
            Claimed::Replay(original) => {
                tx.rollback().await.map_err(engine)?;
                return AdjustHeatResponse::decode(original.as_slice()).map_err(|e| {
                    tracing::error!(error = %e, "memory-db stored a claim it cannot decode");
                    Failure::Status(Status::internal("storage error"))
                });
            }
            Claimed::Differs => {
                return Err(Status::invalid_argument(idem::DIFFERENT_REQUEST).into())
            }
            Claimed::DifferentOperation => {
                return Err(Status::invalid_argument(idem::DIFFERENT_OPERATION).into())
            }
        }

        // THE SECOND LOCK WAIT, on the memory row: re-armed from what is left
        // (ADR-1919 (3)). `record` after it updates the claim row this
        // transaction took, so it waits on no one.
        txn::Held::relock(&mut tx, deadline, ceiling).await?;
        let heat = match update(&mut tx, adjust).await {
            Ok(Some(heat)) if heat.is_finite() => heat,
            Ok(Some(_)) => {
                tx.rollback().await.map_err(engine)?;
                return Err(Status::invalid_argument(NOT_FINITE_TEXT).into());
            }
            Ok(None) => {
                tx.rollback().await.map_err(engine)?;
                return Err(Status::not_found(NOT_FOUND_TEXT).into());
            }
            Err(e) if is_out_of_range(&e) => {
                tracing::debug!(error = %e, "AdjustHeat result out of range");
                tx.rollback().await.map_err(engine)?;
                return Err(Status::invalid_argument(NOT_FINITE_TEXT).into());
            }
            Err(e) => return Err(engine(e)),
        };

        let response = AdjustHeatResponse { heat };
        idem::pg::record(&mut tx, &table, &adjust.claim, &response.encode_to_vec())
            .await
            .map_err(idem_failure)?;
        tx.commit().await.map_err(engine)?;
        Ok(response)
    }
}

/// The one statement. `None` when no row is in reach.
async fn update(
    tx: &mut Transaction<'_, Postgres>,
    adjust: &Adjust<'_>,
) -> Result<Option<f64>, sqlx::Error> {
    let mut query = Builder::new("UPDATE memory SET heat = CASE WHEN abs(heat) < ");
    query.push_bind(adjust.floor);
    query.push(" THEN 0::DOUBLE PRECISION ELSE heat * ");
    query.push_bind(adjust.decay);
    query.push(" END + ");
    query.push_bind(adjust.delta);
    query.push(" WHERE id = ");
    query.push_bind(adjust.id.to_string());
    query.push(" AND owner_user_id = ");
    query.push_bind(adjust.scope.user_id.clone());
    query.push(" AND project_id = ");
    query.push_bind(adjust.scope.project_id.clone());
    query.push(" AND ");
    query.push(LIVE);
    query.push(" RETURNING heat");
    query
        .build_query_scalar::<f64>()
        .fetch_optional(&mut **tx)
        .await
}

fn is_out_of_range(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|d| d.code())
        .is_some_and(|code| code == OUT_OF_RANGE)
}

#[cfg(test)]
mod tests;
