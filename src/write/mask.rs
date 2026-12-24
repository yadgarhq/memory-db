//! The columns an `UpdateMemory` may write, and how an `update_mask` names
//! them.
//!
//! **A MASK IS A SET.** The paths are sorted and de-duplicated here, once, so
//! the statement, the payload and the refusal all see one order: a retry
//! whose paths arrive in another order is the same write and replays (plan
//! M4, "the paths are sorted").
//!
//! **ONLY MASKED VALUES ARE READ.** An unmasked field is ignored whatever it
//! holds, so it is neither checked nor fingerprinted: a value nobody asked to
//! write cannot refuse a write.
//!
//! Nothing here touches the engine. Every refusal is `INVALID_ARGUMENT`
//! naming the field, before a connection is taken.

use prost_types::FieldMask;
use tonic::Status;

use super::validate;
use crate::pb::yadgar::memory::v1::Memory;
use crate::sql::no_nul;

/// A path `UpdateMemory` may write. The order of the variants is the sorted
/// order of their names, which [`Field::ALL`]'s test pins.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Field {
    AnchorReason,
    Content,
    Heat,
    IsAnchor,
    ProvenanceAgent,
    SourcePath,
    Stability,
    Tags,
    ValidUntil,
}

impl Field {
    /// Every allowed path (plan, Behaviour, Update). `meta.visibility`,
    /// `meta.team_id`, `number` and every other path are not here, so they
    /// are refused.
    pub const ALL: [Field; 9] = [
        Field::AnchorReason,
        Field::Content,
        Field::Heat,
        Field::IsAnchor,
        Field::ProvenanceAgent,
        Field::SourcePath,
        Field::Stability,
        Field::Tags,
        Field::ValidUntil,
    ];

    /// The mask path, which is also the column name.
    pub fn path(self) -> &'static str {
        match self {
            Field::AnchorReason => "anchor_reason",
            Field::Content => "content",
            Field::Heat => "heat",
            Field::IsAnchor => "is_anchor",
            Field::ProvenanceAgent => "provenance_agent",
            Field::SourcePath => "source_path",
            Field::Stability => "stability",
            Field::Tags => "tags",
            Field::ValidUntil => "valid_until",
        }
    }

    fn named(path: &str) -> Option<Field> {
        Field::ALL.into_iter().find(|f| f.path() == path)
    }
}

/// A checked mask: the fields to write, sorted and distinct, and the
/// `valid_until` to bind when it is one of them.
#[derive(Debug, PartialEq)]
pub struct Mask {
    pub fields: Vec<Field>,
    /// `valid_until` as (seconds, microseconds), when masked and set.
    pub valid_until: Option<(i64, i64)>,
}

impl Mask {
    pub fn has(&self, field: Field) -> bool {
        self.fields.contains(&field)
    }

    /// `is_anchor` masked and false: the update also clears
    /// `anchor_reason` (`UpdateMemoryRequest.memory`).
    pub fn clears_anchor(&self, memory: &Memory) -> bool {
        self.has(Field::IsAnchor) && !memory.is_anchor
    }
}

/// Check `mask` against `memory` and return it as a set.
pub fn of(mask: Option<&FieldMask>, memory: &Memory) -> Result<Mask, Status> {
    let paths = mask.map(|m| m.paths.as_slice()).unwrap_or_default();
    if paths.is_empty() {
        return Err(Status::invalid_argument(
            "update_mask is empty; name at least one field to write",
        ));
    }
    let mut fields = paths
        .iter()
        .map(|path| {
            Field::named(path).ok_or_else(|| {
                Status::invalid_argument(format!(
                    "update_mask path {path:?} is not one UpdateMemory writes; the allowed \
                     paths are {}",
                    Field::ALL.map(Field::path).join(", ")
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    fields.sort();
    fields.dedup();
    let mut mask = Mask {
        fields,
        valid_until: None,
    };
    values(&mut mask, memory)?;
    Ok(mask)
}

/// The checks `CreateMemory` makes, on the masked values only.
fn values(mask: &mut Mask, memory: &Memory) -> Result<(), Status> {
    for field in mask.fields.clone() {
        match field {
            Field::Content => no_nul("memory.content", &memory.content)?,
            Field::Tags => {
                for tag in &memory.tags {
                    no_nul("memory.tags", tag)?;
                }
            }
            Field::SourcePath => {
                validate::bounded("memory.source_path", memory.source_path.as_deref(), 1024)?
            }
            Field::ProvenanceAgent => validate::bounded(
                "memory.provenance_agent",
                memory.provenance_agent.as_deref(),
                64,
            )?,
            Field::AnchorReason => validate::anchor_reason(memory.anchor_reason.as_deref())?,
            Field::ValidUntil => {
                mask.valid_until = memory
                    .valid_until
                    .as_ref()
                    .map(validate::valid_until)
                    .transpose()?
            }
            Field::Heat => finite("memory.heat", memory.heat)?,
            Field::Stability => finite("memory.stability", memory.stability)?,
            Field::IsAnchor => {}
        }
    }
    Ok(())
}

/// `DOUBLE PRECISION` holds NaN and the infinities; a heat or stability of
/// either would poison every ranking that reads it.
fn finite(field: &str, value: f64) -> Result<(), Status> {
    if !value.is_finite() {
        return Err(Status::invalid_argument(format!(
            "{field} is {value}; it must be a finite number"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
