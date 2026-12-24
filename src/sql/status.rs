//! How an engine error becomes a status.
//!
//! Every caller input memory-db can be refused for is refused BEFORE a
//! statement runs (`write::validate`, `sql::no_nul`), so an engine error here is
//! either transient or a defect. Transient ones are retryable statuses; a
//! defect is an opaque `INTERNAL`, logged, never echoed.

use tonic::Status;

pub fn internal(e: sqlx::Error) -> Status {
    if matches!(e, sqlx::Error::PoolTimedOut) {
        tracing::warn!(error = %e, "memory-db pool exhausted; the caller may retry");
        return Status::unavailable("no connection was free in time — retry");
    }
    if let sqlx::Error::Database(db) = &e {
        if contended(db.as_ref()) {
            tracing::warn!(error = %e, "memory-db lock contention; the caller may retry");
            return Status::aborted("the write could not be serialised — retry");
        }
    }
    tracing::error!(error = %e, "memory-db engine error");
    Status::internal("storage error")
}

/// PostgreSQL's serialisation failure and deadlock (`yadgar_store::sqlstate`
/// classifies the same two).
fn contended(db: &dyn sqlx::error::DatabaseError) -> bool {
    matches!(db.code().as_deref(), Some("40001") | Some("40P01"))
}

#[cfg(test)]
mod tests {
    use super::internal;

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
    fn serialisation_failure_and_deadlock_are_aborted() {
        for code in ["40001", "40P01"] {
            let status = internal(sqlx::Error::Database(Box::new(Engine(code))));
            assert_eq!(status.code(), tonic::Code::Aborted, "{code}");
        }
    }

    #[test]
    fn any_other_engine_error_is_an_opaque_internal() {
        let status = internal(sqlx::Error::Database(Box::new(Engine("22021"))));
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), "storage error");
    }
}
