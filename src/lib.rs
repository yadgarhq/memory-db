//! `memory-db` — the only writer of memories (D4, D87).
//!
//! It holds no business rules. Its job is the boundary: one call is one
//! transaction (D5), and the logic service `memory` reaches this store only
//! over gRPC — never by opening a connection of its own.
//!
//! It runs on PostgreSQL 17 or later and on nothing else (ADR-1638). M2 of
//! `plans/the-memory-module.md` builds boot, TLS and the schema; every
//! `MemoryDbService` RPC answers `UNIMPLEMENTED` until M3 and M4.

#![forbid(unsafe_code)]

pub mod boot;
pub mod rotate;
pub mod schema;
pub mod service;

/// Generated from the vendored contract (D16, D70).
///
/// The module tree MIRRORS the protobuf package path, and has to: generated
/// cross-package references are emitted as `super::super::common::v1::Meta`, so
/// a flattened tree fails to compile with an error that points at generated code
/// rather than at this file.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod memory {
            pub mod v1 {
                tonic::include_proto!("yadgar.memory.v1");
            }
        }
    }
}
