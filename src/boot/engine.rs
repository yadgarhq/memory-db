//! D7's engine check, on PostgreSQL (ADR-1638).
//!
//! memory-db runs on PostgreSQL 17 or later and on nothing else. The check runs
//! on a connection of its own, BEFORE the pool exists, so a wrong engine is a
//! crash loop and never a pod that accepts traffic and fails queries (D69).
//!
//! **WHAT IS ASSERTED, AND WHAT IS PROBED.** This module reads the server's
//! identity (`server_version_num`) and ASSERTS the capabilities that every
//! PostgreSQL 17 has, each recorded as [`Determination::Asserted`] with the
//! version it saw. What identity cannot tell — whether THIS database has the
//! `vector` and `pg_textsearch` extensions — `yadgar-store`'s
//! `probe::pg::probe_into` asks on the same connection, recording each as
//! `Determination::Probed`. M11 requires `fulltext-bm25`; M18 requires
//! `vector`.

use sqlx::{Connection, PgConnection};
use yadgar_store::capability::{Capability, CapabilityReport, CapabilitySet, Determination};
use yadgar_store::credentials::Secret;
use yadgar_store::pool::pg::PgPoolConfig;

use super::{probe_connect_options, BootError};

/// The oldest server this module runs on, as PostgreSQL's `server_version_num`
/// spells it (ADR-1638: PostgreSQL 17 or later).
pub const MIN_SERVER_VERSION_NUM: i64 = 170_000; // ADR-0569-EXCEPTION(CC): ruled by ADR-1638, not a tunable.

/// What this module needs of its engine (D69).
///
/// `fulltext-bm25` from M11: `SearchMemories` scores with pg_textsearch, and
/// migration 3 builds its `bm25` index. `vector` from M18: migrations 4 and 5
/// add a `vector(384)` column and its HNSW index, and the vector arm reads it.
pub fn required() -> CapabilitySet {
    CapabilitySet::from([
        Capability::Transactions,
        Capability::RowLocking,
        Capability::FullTextBm25,
        Capability::Vector,
    ])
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
/// later, probe the two extensions, and return what it offers.
///
/// The probe runs OUTSIDE a transaction, on this connection: an absent
/// extension is a rejected statement, which would abort an enclosing one.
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
    let number: i64 = number.trim().parse().unwrap_or(0);
    let mut report = asserted(&observed, number).ok_or(BootError::PostgresTooOld {
        dsn: config.dsn(),
        observed,
        number,
    })?;
    yadgar_store::probe::pg::probe_into(&mut conn, &mut report)
        .await
        .map_err(engine)?;
    conn.close().await.map_err(engine)?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// M11 requires `fulltext-bm25`; M18 requires `vector`.
    #[test]
    fn m18_requires_fulltext_bm25_and_vector() {
        let required = required();
        assert!(required.contains(Capability::FullTextBm25));
        assert!(required.contains(Capability::Vector));
        assert_eq!(
            required_names(),
            "transactions,vector,fulltext-bm25,row-locking"
        );
    }

    /// Identity alone never satisfies M18 either: `vector` is probed, never
    /// asserted.
    #[test]
    fn identity_alone_does_not_satisfy_m18() {
        let report = asserted("17.12", 170_012).expect("17 is supported");
        assert!(!report.offers(Capability::Vector), "never asserted");
    }

    /// Identity alone never satisfies M11: `fulltext-bm25` is probed, never
    /// asserted, so an asserted-only report names it as the gap.
    #[test]
    fn identity_alone_does_not_satisfy_m11() {
        let report = asserted("17.12", 170_012).expect("17 is supported");
        assert!(!report.offers(Capability::FullTextBm25), "never asserted");
        let err = report.satisfies(&required()).expect_err("bm25 is probed");
        assert!(err.to_string().contains("fulltext-bm25"), "{err}");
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
