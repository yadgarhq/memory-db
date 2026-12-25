//! How an engine error becomes a status.
//!
//! Every caller input memory-db can be refused for is refused BEFORE a
//! statement runs (`write::validate`, `sql::no_nul`), so an engine error here is
//! either transient or a defect. Transient ones are retryable statuses; a
//! defect is an opaque `INTERNAL`, logged, never echoed.

use tonic::Status;
use yadgar_store::sqlstate::{self, Contention};

pub fn internal(e: sqlx::Error) -> Status {
    if matches!(e, sqlx::Error::PoolTimedOut) {
        tracing::warn!(error = %e, "memory-db pool exhausted; the caller may retry");
        return Status::unavailable("no connection was free in time — retry");
    }
    if let Some(status) = contended(&e) {
        tracing::warn!(error = %e, "memory-db lock contention; the caller may retry");
        return status;
    }
    tracing::error!(error = %e, "memory-db engine error");
    Status::internal("storage error")
}

/// The status of a lock-contention or serialisation error, `None` for any
/// other. ADR-1616 classes first; the serialisation failure keeps `ABORTED`.
fn contended(e: &sqlx::Error) -> Option<Status> {
    if let Some(c) = sqlstate::classify(e) {
        return Some(contention(c));
    }
    serialisation_failure(e).then(|| Status::aborted("the write could not be serialised — retry"))
}

/// ADR-1616's answer for a contention class, once its retries are spent or
/// when it has none: `UNAVAILABLE`, the code clients already retry.
pub fn contention(_class: Contention) -> Status {
    Status::unavailable("the request met lock contention it could not get past — retry")
}

/// PostgreSQL's serialisation failure. `sqlstate::classify` answers `None` for
/// it (store v0.9.0: ADR-1616 rules on a deadlock and a lock timeout only), so
/// it keeps `ABORTED`. A deadlock (`40P01`) is NOT matched here.
fn serialisation_failure(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .is_some_and(|db| db.code().as_deref() == Some("40001"))
}

#[cfg(test)]
mod tests {
    use super::{contention, internal};
    use yadgar_store::sqlstate::Contention;

    #[derive(Debug)]
    struct Engine(&'static str);
    impl std::fmt::Display for Engine {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }
    impl std::error::Error for Engine {}
    impl sqlx::error::DatabaseError for Engine {
        fn message(&self) -> &str {
            self.0
        }
        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some(self.0.into())
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    #[test]
    fn a_pool_timeout_is_unavailable() {
        assert_eq!(
            internal(sqlx::Error::PoolTimedOut).code(),
            tonic::Code::Unavailable
        );
    }

    #[test]
    fn a_serialisation_failure_40001_is_aborted() {
        // `classify` answers `None` for 40001 (store v0.9.0): ADR-1616 rules on
        // a deadlock and a lock timeout only, so this keeps its status.
        let status = internal(sqlx::Error::Database(Box::new(Engine("40001"))));
        assert_eq!(status.code(), tonic::Code::Aborted);
    }

    #[test]
    fn a_deadlock_40p01_is_never_aborted() {
        // The engine's real 40P01 is in `tests/sqlstate.rs`. A bare SQLSTATE
        // string is not what `classify` reads, and no string path may map it
        // to ABORTED.
        let status = internal(sqlx::Error::Database(Box::new(Engine("40P01"))));
        assert_ne!(status.code(), tonic::Code::Aborted);
        assert_eq!(
            contention(Contention::Deadlock).code(),
            tonic::Code::Unavailable
        );
    }

    #[test]
    fn a_lock_timeout_55p03_is_unavailable() {
        assert_eq!(
            contention(Contention::LockTimeout).code(),
            tonic::Code::Unavailable
        );
    }

    #[test]
    fn any_other_engine_error_is_an_opaque_internal() {
        let status = internal(sqlx::Error::Database(Box::new(Engine("22021"))));
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "storage error");
    }
}
