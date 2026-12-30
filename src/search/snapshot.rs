//! The search's transaction and the stale probe that reads it (M18, M31).
//!
//! Every statement of a search that carries a query vector runs in one
//! transaction: ADR-1832's HNSW settings set LOCAL to it, and REPEATABLE READ,
//! READ ONLY, so the stale probe (`stale_vectors`, ADR-1896) reads the same
//! snapshot as the arms.

use sqlx::{PgPool, Postgres, Transaction};
use tonic::Status;
use yadgar_dial::Deadline;

use super::filters;
use crate::pb::yadgar::memory::v1::SearchMemoriesRequest;
use crate::project_arm::ProjectArm;
use crate::sql::{engine, internal, scope_of, Builder, Failure, Reach, Readable};
use crate::txn;

/// `hnsw.ef_search` on every vector read.
const HNSW_EF_SEARCH: i32 = 200; // ADR-0569-EXCEPTION(CC): ruled by ADR-1832, not a tunable.
/// `hnsw.iterative_scan` on every vector read.
const HNSW_ITERATIVE_SCAN: &str = "relaxed_order"; // ADR-0569-EXCEPTION(CC): ruled by ADR-1832, not a tunable.

/// A transaction on `held` with ADR-1832's HNSW settings, set with `SET
/// LOCAL` so they end with it.
///
/// **REPEATABLE READ, READ ONLY** (M31): every statement in it reads one
/// snapshot, so the stale probe sees exactly the rows the arms saw, and the
/// engine refuses any write. `SET TRANSACTION` is legal here: `begin_write`'s
/// `SET LOCAL` is no query, and PostgreSQL rejects the change only after the
/// first query. A read-only transaction at this level never fails to
/// serialize.
///
/// `begin_write` for the `BEGIN` it guards and the `lock_timeout` it sets: a
/// read takes no row lock, but the timeout still bounds a wait behind a
/// migration's table lock.
pub(super) async fn vector_transaction(
    held: &mut txn::Held,
    deadline: Deadline,
) -> Result<Transaction<'_, Postgres>, Failure> {
    let mut tx = held.begin_write(deadline).await?;
    // `SET` takes no bind parameter; both values are constants above.
    let set = format!(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY; \
         SET LOCAL hnsw.iterative_scan = {HNSW_ITERATIVE_SCAN}; \
         SET LOCAL hnsw.ef_search = {HNSW_EF_SEARCH}"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(set))
        .execute(&mut *tx)
        .await
        .map_err(engine)?;
    Ok(tx)
}

/// `hnsw.iterative_scan` and `hnsw.ef_search` inside the vector arm's
/// transaction, then on the same connection after it commits.
///
/// For `tests/search_vector.rs`: it opens the transaction the vector arm
/// opens, so a missing `BEGIN` (where `SET LOCAL` does nothing) or a
/// session-wide `SET` shows in the answer.
#[allow(clippy::type_complexity)]
pub async fn hnsw_settings_probe(
    pool: &PgPool,
) -> Result<
    (
        (Option<String>, Option<String>),
        (Option<String>, Option<String>),
    ),
    Status,
> {
    const READ: &str = "SELECT current_setting('hnsw.iterative_scan', true), \
                        current_setting('hnsw.ef_search', true)";
    let mut held = txn::acquire(pool, Deadline::none()).await?;
    let inside = {
        let mut tx = vector_transaction(&mut held, Deadline::none())
            .await
            .map_err(|_| Status::internal("probe"))?;
        let inside: (Option<String>, Option<String>) = sqlx::query_as(READ)
            .fetch_one(&mut *tx)
            .await
            .map_err(internal)?;
        tx.commit().await.map_err(internal)?;
        inside
    };
    let after: (Option<String>, Option<String>) = sqlx::query_as(READ)
        .fetch_one(held.conn())
        .await
        .map_err(internal)?;
    Ok((inside, after))
}

/// `transaction_isolation` and `transaction_read_only` inside the search's
/// transaction.
///
/// For `tests/search_stale.rs`: the stale probe reads the arms' snapshot only
/// if the transaction is REPEATABLE READ.
pub async fn snapshot_probe(pool: &PgPool) -> Result<(String, String), Status> {
    const READ: &str = "SELECT current_setting('transaction_isolation'), \
                        current_setting('transaction_read_only')";
    let mut held = txn::acquire(pool, Deadline::none()).await?;
    let mut tx = vector_transaction(&mut held, Deadline::none())
        .await
        .map_err(|_| Status::internal("probe"))?;
    let read: (String, String) = sqlx::query_as(READ)
        .fetch_one(&mut *tx)
        .await
        .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(read)
}

/// `EXPLAIN (ANALYZE, BUFFERS)` of the stale probe [`SearchMemories`] would
/// run for `req`, in the search's own transaction, as one text block.
///
/// For the plan M31 asks the PR to record.
pub async fn stale_probe_explain(
    pool: &PgPool,
    project_arm: ProjectArm,
    req: &SearchMemoriesRequest,
) -> Result<String, Status> {
    let reach = Reach::read(scope_of(&req.scope)?, project_arm)?;
    let readable = reach.readable()?;
    let mut explain = probe(EXPLAIN, &readable, req);
    let mut held = txn::acquire(pool, Deadline::none()).await?;
    let mut tx = vector_transaction(&mut held, Deadline::none())
        .await
        .map_err(|_| Status::internal("probe"))?;
    let lines: Vec<String> = explain
        .build_query_scalar()
        .fetch_all(&mut *tx)
        .await
        .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(lines.join("\n"))
}

/// The stale probe (M31): does any row of the read set carry a checkpoint
/// other than the query's?
///
/// ```sql
/// SELECT EXISTS (SELECT 1 FROM memory WHERE <read predicate>
///   AND embedding_checkpoint_sha256 IS NOT NULL
///   AND embedding_checkpoint_sha256 <> c <exclude_ids, require_tags>)
/// ```
///
/// - The read set is the arms' predicate and filters, with no BM25 match and
///   no checkpoint match: a stale row ranked below `limit`, or one that
///   misses `query_text`, still counts (memory.proto).
/// - A row with no vector (a null checkpoint) is not stale. `<>` alone
///   already yields NULL there; `IS NOT NULL` says so in the text.
pub(super) fn stale(readable: &Readable<'_>, req: &SearchMemoriesRequest) -> Builder {
    probe("", readable, req)
}

/// What [`stale_probe_explain`] puts before the probe.
const EXPLAIN: &str = "EXPLAIN (ANALYZE, BUFFERS) ";

/// [`stale`] after `prefix`: empty for the search, [`EXPLAIN`] for the plan.
fn probe(prefix: &str, readable: &Readable<'_>, req: &SearchMemoriesRequest) -> Builder {
    let mut query = Builder::new(format!(
        "{prefix}SELECT EXISTS (SELECT 1 FROM memory WHERE "
    ));
    readable.push(&mut query);
    query.push(
        " AND embedding_checkpoint_sha256 IS NOT NULL \
         AND embedding_checkpoint_sha256 <> ",
    );
    query.push_bind(req.query_embedding_checkpoint_sha256.clone());
    filters(&mut query, req);
    query.push(")");
    query
}
