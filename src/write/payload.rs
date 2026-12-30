//! What D9's fingerprint is taken over, for the three writes.
//!
//! **CREATE.**
//! The fields `CreateMemoryRequest`'s comment names, and only those: content,
//! tags (in order), source_path, provenance_agent, is_anchor, anchor_reason,
//! valid_until, meta.visibility, meta.team_id and meta.derived_from (in order;
//! D26 lineage, appended only when non-empty). `scope` and `idempotency`
//! are excluded, ignored `Meta` fields are excluded, and refused fields never
//! reach a claim. `meta.visibility` is the value AS SENT, before the default
//! resolves it: a retry under the same key replays the first answer even if
//! the project's class changed in between (`Scope.project_class`).
//!
//! **AN UNAMBIGUOUS ENCODING, NOT A CONCATENATION.** Every field is written
//! with a tag, every string with its length, and every optional with a
//! presence byte, so no two different payloads encode to the same bytes:
//! tags `["ab"]` and `["a", "b"]` differ, and an absent `source_path` differs
//! from an empty one.
//!
//! **UPDATE** (plan, Idempotency): `id`, `expect_version`, the mask paths
//! sorted, and the value of each masked field. Unmasked fields are excluded,
//! because they are not written. `scope` and `idempotency` are excluded.
//! `UpdateMemoryRequest` carries no `unverified_actor`, so none is excluded
//! by hand: the payload is a list of what IS covered, never a request with
//! fields cleared.
//!
//! **DELETE**: `id` and `expect_version`.

use super::mask::{Field, Mask};
use crate::pb::yadgar::memory::v1::Memory;

pub fn create(memory: &Memory) -> Vec<u8> {
    let mut out = Vec::new();
    let meta = memory.meta.clone().unwrap_or_default();
    string(&mut out, 1, &memory.content);
    out.push(2);
    out.extend_from_slice(&(memory.tags.len() as u64).to_le_bytes());
    for tag in &memory.tags {
        string(&mut out, 3, tag);
    }
    optional(&mut out, 4, memory.source_path.as_deref());
    optional(&mut out, 5, memory.provenance_agent.as_deref());
    out.push(6);
    out.push(u8::from(memory.is_anchor));
    optional(&mut out, 7, memory.anchor_reason.as_deref());
    timestamp(&mut out, 8, memory.valid_until.as_ref());
    out.push(9);
    out.extend_from_slice(&meta.visibility.to_le_bytes());
    string(&mut out, 10, &meta.team_id);
    // Tagged and appended only when non-empty, so a create that names no
    // lineage fingerprints as it did before `derived_from` was stored and an
    // in-flight claim still replays across the upgrade.
    if !meta.derived_from.is_empty() {
        out.push(11);
        out.extend_from_slice(&(meta.derived_from.len() as u64).to_le_bytes());
        for urn in &meta.derived_from {
            string(&mut out, 12, urn);
        }
    }
    out
}

pub fn update(id: &str, expect_version: u64, mask: &Mask, memory: &Memory) -> Vec<u8> {
    let mut out = Vec::new();
    string(&mut out, 1, id);
    out.push(2);
    out.extend_from_slice(&expect_version.to_le_bytes());
    out.push(3);
    out.extend_from_slice(&(mask.fields.len() as u64).to_le_bytes());
    // `mask.fields` is sorted and distinct (`mask::of`), so the paths and the
    // values after them are in one order whatever order the caller sent.
    for field in &mask.fields {
        string(&mut out, 4, field.path());
        masked(&mut out, *field, memory);
    }
    out
}

pub fn delete(id: &str, expect_version: u64) -> Vec<u8> {
    let mut out = Vec::new();
    string(&mut out, 1, id);
    out.push(2);
    out.extend_from_slice(&expect_version.to_le_bytes());
    out
}

/// The value of one masked field, tagged as `create` tags it.
fn masked(out: &mut Vec<u8>, field: Field, memory: &Memory) {
    match field {
        Field::Content => string(out, 1, &memory.content),
        Field::Tags => {
            out.push(2);
            out.extend_from_slice(&(memory.tags.len() as u64).to_le_bytes());
            for tag in &memory.tags {
                string(out, 3, tag);
            }
        }
        Field::SourcePath => optional(out, 4, memory.source_path.as_deref()),
        Field::ProvenanceAgent => optional(out, 5, memory.provenance_agent.as_deref()),
        Field::IsAnchor => {
            out.push(6);
            out.push(u8::from(memory.is_anchor));
        }
        Field::AnchorReason => optional(out, 7, memory.anchor_reason.as_deref()),
        Field::ValidUntil => timestamp(out, 8, memory.valid_until.as_ref()),
        Field::Heat => {
            out.push(11);
            out.extend_from_slice(&memory.heat.to_bits().to_le_bytes());
        }
        Field::Stability => {
            out.push(12);
            out.extend_from_slice(&memory.stability.to_bits().to_le_bytes());
        }
    }
}

fn timestamp(out: &mut Vec<u8>, tag: u8, value: Option<&prost_types::Timestamp>) {
    out.push(tag);
    match value {
        Some(t) => {
            out.push(1);
            out.extend_from_slice(&t.seconds.to_le_bytes());
            out.extend_from_slice(&t.nanos.to_le_bytes());
        }
        None => out.push(0),
    }
}

fn string(out: &mut Vec<u8>, tag: u8, value: &str) {
    out.push(tag);
    out.extend_from_slice(&(value.len() as u64).to_le_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn optional(out: &mut Vec<u8>, tag: u8, value: Option<&str>) {
    match value {
        Some(v) => {
            out.push(1);
            string(out, tag, v);
        }
        None => {
            out.push(0);
            out.push(tag);
        }
    }
}

#[cfg(test)]
mod tests;
