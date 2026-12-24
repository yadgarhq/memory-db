//! The M3 fixtures: scopes, requests, and direct reads of the table.
//!
//! Scope `S1` is user `u1`, project `P_A`, teams `["t1"]`, project class ORG,
//! with `owner_reads_own_record` stated ON at the organisation (task-db's
//! `tests/support/mod.rs:60` fixture). Project ids are opaque URNs
//! (ADR-1781): nothing in memory-db reads their shape, so neither do these.

use std::collections::HashMap;

use prost_types::FieldMask;
use tonic::{Request, Status};
use yadgar_memory_db::pb::yadgar::common::v1::{
    Idempotency, InheritedSetting, Meta, Scope, ScopeProjectClass, SettingValue, Visibility,
};
use yadgar_memory_db::pb::yadgar::memory::v1::memory_db_service_server::MemoryDbService as _;
use yadgar_memory_db::pb::yadgar::memory::v1::*;

use super::World;

pub const U1: &str = "u1";
pub const U2: &str = "u2";
/// The project the plan calls `acme/a`, as the URN the gateway resolves it to.
pub const P_A: &str = "yadgar:project:0192f3c1-8a4e-7c2d-9b11-00000000000a";
/// `acme/b`.
pub const P_B: &str = "yadgar:project:0192f3c1-8a4e-7c2d-9b11-00000000000b";
/// `acme`, the parent name of `acme/a`: a different project, a different URN.
pub const P_ACME: &str = "yadgar:project:0192f3c1-8a4e-7c2d-9b11-0000000000ac";
pub const T1: &str = "yadgar:tag:0192f3c1-8a4e-7c2d-9b11-5f0e7a3d84c6";
pub const T2: &str = "yadgar:tag:0192f3c1-8a4e-7c2d-9b11-5f0e7a3d84c7";
pub const ID_RE: &str = "^yadgar:memory:[0-9a-f-]{36}$";

/// ADR-0522's setting, stated ON at the organisation and locked.
pub fn setting_on() -> Option<InheritedSetting> {
    Some(InheritedSetting {
        org_value: SettingValue::On as i32,
        org_locked: true,
        team_override: HashMap::new(),
    })
}

/// A scope with the setting stated ON.
pub fn scope(user: &str, project: &str, class: ScopeProjectClass) -> Scope {
    Scope {
        user_id: user.into(),
        project_id: project.into(),
        team_ids: vec!["t1".into()],
        request_id: "r".into(),
        owner_reads_own_record: setting_on(),
        project_class: class as i32,
        ..Default::default()
    }
}

/// `S1`.
pub fn s1() -> Scope {
    scope(U1, P_A, ScopeProjectClass::Org)
}

/// A memory with content `c1` and tags `[T1, T2]`, no `meta`.
pub fn c1() -> Memory {
    Memory {
        content: "c1".into(),
        tags: vec![T1.into(), T2.into()],
        ..Default::default()
    }
}

/// `memory` with only `meta.visibility` and `meta.team_id` set.
pub fn with_visibility(memory: Memory, visibility: Visibility, team: &str) -> Memory {
    Memory {
        meta: Some(Meta {
            visibility: visibility as i32,
            team_id: team.into(),
            ..Default::default()
        }),
        ..memory
    }
}

/// A fresh key each call, unless the test states one.
pub fn fresh_key() -> String {
    format!("k-{}", uuid_like())
}

fn uuid_like() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    format!("{nanos}-{}", N.fetch_add(1, Ordering::Relaxed))
}

impl World {
    pub async fn create_keyed(
        &self,
        scope: &Scope,
        memory: Memory,
        key: &str,
    ) -> Result<CreateMemoryResponse, Status> {
        self.db
            .create_memory(Request::new(CreateMemoryRequest {
                idempotency: Some(Idempotency { key: key.into() }),
                scope: Some(scope.clone()),
                memory: Some(memory),
            }))
            .await
            .map(|r| r.into_inner())
    }

    pub async fn create(
        &self,
        scope: &Scope,
        memory: Memory,
    ) -> Result<CreateMemoryResponse, Status> {
        self.create_keyed(scope, memory, &fresh_key()).await
    }

    /// Create and return the id, panicking on a refusal.
    pub async fn created(&self, scope: &Scope, memory: Memory) -> String {
        self.create(scope, memory)
            .await
            .expect("create")
            .meta
            .expect("meta")
            .id
    }

    pub async fn get(&self, scope: &Scope, id: &str) -> Result<Memory, Status> {
        self.db
            .get_memory(Request::new(GetMemoryRequest {
                scope: Some(scope.clone()),
                id: id.into(),
            }))
            .await
            .map(|r| r.into_inner().memory.expect("memory"))
    }

    pub async fn batch(&self, scope: &Scope, ids: &[String]) -> Result<Vec<Memory>, Status> {
        self.db
            .batch_get_memories(Request::new(BatchGetMemoriesRequest {
                scope: Some(scope.clone()),
                ids: ids.to_vec(),
            }))
            .await
            .map(|r| r.into_inner().memories)
    }

    pub async fn list(
        &self,
        scope: &Scope,
        page_size: i32,
        page_token: &str,
    ) -> Result<ListMemoriesResponse, Status> {
        self.db
            .list_memories(Request::new(ListMemoriesRequest {
                scope: Some(scope.clone()),
                page_size,
                page_token: page_token.into(),
            }))
            .await
            .map(|r| r.into_inner())
    }

    /// `UpdateMemory` with `key`, `expect_version`, `memory` and `paths`.
    pub async fn update_keyed(
        &self,
        scope: &Scope,
        id: &str,
        expect_version: u64,
        memory: Memory,
        paths: &[&str],
        key: &str,
    ) -> Result<UpdateMemoryResponse, Status> {
        self.db
            .update_memory(Request::new(UpdateMemoryRequest {
                idempotency: Some(Idempotency { key: key.into() }),
                scope: Some(scope.clone()),
                id: id.into(),
                expect_version,
                memory: Some(memory),
                update_mask: Some(FieldMask {
                    paths: paths.iter().map(|p| (*p).to_string()).collect(),
                }),
            }))
            .await
            .map(|r| r.into_inner())
    }

    /// The same, with a fresh key.
    pub async fn update(
        &self,
        scope: &Scope,
        id: &str,
        expect_version: u64,
        memory: Memory,
        paths: &[&str],
    ) -> Result<UpdateMemoryResponse, Status> {
        self.update_keyed(scope, id, expect_version, memory, paths, &fresh_key())
            .await
    }

    /// `DeleteMemory` with `key`.
    pub async fn delete_keyed(
        &self,
        scope: &Scope,
        id: &str,
        expect_version: u64,
        key: &str,
    ) -> Result<DeleteMemoryResponse, Status> {
        self.db
            .delete_memory(Request::new(DeleteMemoryRequest {
                idempotency: Some(Idempotency { key: key.into() }),
                scope: Some(scope.clone()),
                id: id.into(),
                expect_version,
            }))
            .await
            .map(|r| r.into_inner())
    }

    /// The same, with a fresh key.
    pub async fn delete(
        &self,
        scope: &Scope,
        id: &str,
        expect_version: u64,
    ) -> Result<DeleteMemoryResponse, Status> {
        self.delete_keyed(scope, id, expect_version, &fresh_key())
            .await
    }

    /// The refusal text for an id no row has: what every CAS refusal must
    /// read as, on both write RPCs.
    pub async fn missing_id_refusal(&self, scope: &Scope) -> (String, String) {
        let missing = "yadgar:memory:00000000-0000-7000-8000-000000000000";
        let update = self
            .update(scope, missing, 1, c1(), &["content"])
            .await
            .expect_err("no row has this id");
        let delete = self
            .delete(scope, missing, 1)
            .await
            .expect_err("no row has this id");
        assert_eq!(update.code(), tonic::Code::FailedPrecondition);
        assert_eq!(delete.code(), tonic::Code::FailedPrecondition);
        (update.message().to_string(), delete.message().to_string())
    }

    /// The whole row of `id` as text, read past every predicate, so a test
    /// can say a refused write left it unchanged.
    pub async fn row_text(&self, id: &str) -> String {
        sqlx::query_scalar("SELECT row_to_json(m)::TEXT FROM memory m WHERE id = $1")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .expect("row")
    }

    /// Whether `id`'s `deleted_at` is set, read past every predicate.
    pub async fn is_tombstoned(&self, id: &str) -> bool {
        sqlx::query_scalar("SELECT deleted_at IS NOT NULL FROM memory WHERE id = $1")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .expect("deleted_at")
    }

    /// Rows in `memory`, whatever their state.
    pub async fn rows(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM memory")
            .fetch_one(&self.pool)
            .await
            .expect("count")
    }

    /// The stored visibility of `id`, read past every predicate.
    pub async fn stored_visibility(&self, id: &str) -> i16 {
        sqlx::query_scalar("SELECT visibility FROM memory WHERE id = $1")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .expect("visibility")
    }

    /// Run `UPDATE memory SET <set> WHERE id = $1` past the service, for the
    /// states no M3 RPC writes (a deleted row, an expired one, a value 9).
    pub async fn set(&self, id: &str, set: &'static str) {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE memory SET {set} WHERE id = $1"
        )))
        .bind(id)
        .execute(&self.pool)
        .await
        .expect("update");
    }
}

/// `^yadgar:memory:[0-9a-f-]{36}$`, without a regex crate.
pub fn assert_memory_id(id: &str) {
    let rest = id
        .strip_prefix("yadgar:memory:")
        .unwrap_or_else(|| panic!("{id} does not match {ID_RE}"));
    assert!(
        rest.len() == 36
            && rest
                .chars()
                .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c) || c == '-'),
        "{id} does not match {ID_RE}"
    );
}
