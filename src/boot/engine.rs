//! D7's engine check, on PostgreSQL (ADR-1638).
//!
//! memory-db runs on PostgreSQL 17 or later and on nothing else. The check runs
//! on a connection of its own, BEFORE the pool exists, so a wrong engine is a
//! crash loop and never a pod that accepts traffic and fails queries (D69).
//!
//! **WHAT IS ASSERTED, AND WHAT IS NOT PROBED.** `yadgar-store` v0.8.13 probes
//! capabilities on MariaDB only; the PostgreSQL probe is M10's. So this module
//! reads the server's identity (`server_version_num`) and ASSERTS the
//! capabilities that every PostgreSQL 17 has, each recorded as
//! [`Determination::Asserted`] with the version it saw. It records nothing
//! about `vector` or `fulltext-bm25`: slice 1 requires neither (plan, Engine and
//! boot), and M10 adds the probe that will answer both from `pg_extension`.

use sqlx::{Connection, PgConnection};
use yadgar_store::capability::{Capability, CapabilityReport, CapabilitySet, Determination};
use yadgar_store::credentials::Secret;
use yadgar_store::pool::pg::PgPoolConfig;

use super::{probe_connect_options, BootError};

/// The oldest server this module runs on, as PostgreSQL's `server_version_num`
/// spells it (ADR-1638: PostgreSQL 17 or later).
pub const MIN_SERVER_VERSION_NUM: i64 = 170_000; // ADR-0569-EXCEPTION(CC): ruled by ADR-1638, not a tunable.

/// What this module needs of its engine in slice 1 (D69).
///
/// Not `vector`, not `fulltext-bm25`: M2 boots on a server without either
/// extension (plan, Engine and boot). M11 adds `fulltext-bm25`, M18 `vector`.
pub fn required() -> CapabilitySet {
    CapabilitySet::from([Capability::Transactions, Capability::RowLocking])
}

/// [`required`] as the boot log writes it: comma-separated, in the set's own
/// order, so an operator can grep the line.
pub fn required_names() -> String {
    required()
        .iter()
        .map(Capability::as_str)
        .collect::<Vec<_>>()
        .join(",")
}

/// What a PostgreSQL server of `server_version_num` `number` offers, asserted
/// from its identity. `None` below [`MIN_SERVER_VERSION_NUM`].
///
/// PURE, so a test can state a version without a server.
pub fn asserted(observed: &str, number: i64) -> Option<CapabilityReport> {
    if number < MIN_SERVER_VERSION_NUM {
        return None;
    }
    let mut report = CapabilityReport::default();
    for (cap, conclusion) in [
        (
            Capability::Transactions,
            "transactional DDL and multi-statement transactions with rollback",
        ),
        (Capability::RowLocking, "SELECT ... FOR UPDATE"),
        (Capability::Json, "the jsonb type"),
    ] {
        report.record(
            cap,
            true,
            Determination::Asserted {
                observed_version: format!("PostgreSQL {observed}"),
                conclusion: conclusion.to_string(),
                source: "ADR-1638; PostgreSQL 17 documentation".to_string(),
            },
        );
    }
    Some(report)
}

/// Turn a failed connect into the refusal an operator should read.
///
/// A PROTOCOL error means the bytes that came back were not PostgreSQL's: a
/// MariaDB server greets first, and that greeting is what the client reads in
/// place of its own answer. Every other failure (refused, unreachable,
/// authentication) keeps sqlx's own sentence.
pub fn connect_refusal(config: &PgPoolConfig, source: sqlx::Error) -> BootError {
    let dsn = config.dsn();
    match source {
        sqlx::Error::Protocol(_) => BootError::NotPostgres { dsn, source },
        source => BootError::Engine { dsn, source },
    }
}

/// Connect, read the server's identity, refuse anything but PostgreSQL 17 or
/// later, and return what it offers.
pub async fn check(config: &PgPoolConfig, secret: &Secret) -> Result<CapabilityReport, BootError> {
    let options = probe_connect_options(config, secret)?;
    let mut conn = PgConnection::connect_with(&options)
        .await
        .map_err(|e| connect_refusal(config, e))?;
    let engine = |source| BootError::Engine {
        dsn: config.dsn(),
        source,
    };
    let (observed, number): (String, String) = sqlx::query_as(
        "SELECT current_setting('server_version'), current_setting('server_version_num')",
    )
    .fetch_one(&mut conn)
    .await
    .map_err(engine)?;
    conn.close().await.map_err(engine)?;
    let number: i64 = number.trim().parse().unwrap_or(0);
    asserted(&observed, number).ok_or(BootError::PostgresTooOld {
        dsn: config.dsn(),
        observed,
        number,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slice_1_requires_neither_vector_nor_bm25() {
        let required = required();
        assert!(!required.contains(Capability::Vector));
        assert!(!required.contains(Capability::FullTextBm25));
        assert_eq!(required_names(), "transactions,row-locking");
    }

    #[test]
    fn postgresql_17_satisfies_what_slice_1_requires() {
        let report = asserted("17.12", 170_012).expect("17 is supported");
        report.satisfies(&required()).expect("satisfied");
        assert!(
            !report.offers(Capability::Vector),
            "not probed, never asserted"
        );
        assert!(
            !report.offers(Capability::FullTextBm25),
            "not probed, never asserted"
        );
    }

    /// The boundary, both sides: 17.0 runs, 16.x does not.
    #[test]
    fn postgresql_16_is_refused_and_17_0_is_not() {
        assert!(asserted("16.9", 160_009).is_none());
        assert!(asserted("17.0", 170_000).is_some());
    }

    #[test]
    fn the_assertion_names_the_version_it_saw() {
        let report = asserted("17.12", 170_012).expect("17");
        let how = report
            .determination(Capability::Transactions)
            .expect("recorded")
            .to_string();
        assert!(how.contains("PostgreSQL 17.12"), "{how}");
        assert!(how.contains("ADR-1638"), "{how}");
    }
}
