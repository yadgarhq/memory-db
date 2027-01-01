//! `memory-db` — the only writer of memories (D4, D87).
//!
//! It holds no business rules. Its job is the boundary: one call is one
//! transaction (D5), and the logic service `memory` reaches this store only
//! over gRPC — never by opening a connection of its own.
//!
//! It runs on PostgreSQL 17 or later and on nothing else (ADR-1638). M2 of
//! `plans/the-memory-module.md` built boot, TLS and the schema; M3 serves
//! `CreateMemory` and the three reads; M4 serves `UpdateMemory` and
//! `DeleteMemory`, owner-only compare-and-set writes; M11 serves
//! `SearchMemories`, the BM25 arm on pg_textsearch; M14 serves `AdjustHeat`,
//! the version-neutral heat write; M26 serves `ListHeatTargets`, the heat
//! module's enumeration, behind the per-RPC caller gate; M18 adds the
//! embedding columns, `ListEmbeddingWork` and `SetEmbedding` behind the same
//! gate, and the vector arm of `SearchMemories`; M29 adds the graph outbox,
//! a row in each write's transaction, and `ListGraphOutbox` and
//! `AckGraphOutbox` behind the same gate.

#![forbid(unsafe_code)]

pub mod boot;
pub mod caller;
pub mod embedding;
pub mod graph_outbox;
pub mod heat;
pub mod heat_targets;
pub mod project_arm;
pub mod read;
pub mod rotate;
pub mod rows;
pub mod schema;
pub mod search;
pub mod service;
pub mod setting;
pub mod sql;
pub mod sweep;
pub mod txn;
pub mod write;

/// Generated from the vendored contract (D16, D70).
///
/// The module tree MIRRORS the protobuf package path, and has to: generated
/// cross-package references are emitted as `super::super::common::v1::Meta`, so
/// a flattened tree fails to compile with an error that points at generated code
/// rather than at this file.
///
/// **`clippy::doc_lazy_continuation` IS ALLOWED FOR THE GENERATED FILE THAT
/// NEEDS IT AND NOTHING ELSE**, as `yadgarhq/memory` and `yadgarhq/tag` allow
/// it: memory.proto documents its rules with wrapped bulleted lists, and
/// `prost` re-emits each comment line with one leading space, which the lint
/// reads as an unindented continuation.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod memory {
            #[allow(clippy::doc_lazy_continuation)]
            pub mod v1 {
                tonic::include_proto!("yadgar.memory.v1");
            }
        }
        /// For `ScoreKind` alone (`MemoryHit.score_kind`, M17): memory-db
        /// makes no recall call. recall.proto's other types are generated and
        /// unused here.
        pub mod recall {
            pub mod v1 {
                tonic::include_proto!("yadgar.recall.v1");
            }
        }
        /// For `TagIdSet` alone (`SearchMemoriesRequest.require_tags`):
        /// memory-db makes no tag call (ADR-1799).
        pub mod tag {
            pub mod v1 {
                tonic::include_proto!("yadgar.tag.v1");
            }
        }
    }
}
