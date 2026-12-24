//! What D9's fingerprint is taken over, for `CreateMemory`.
//!
//! The fields `CreateMemoryRequest`'s comment names, and only those: content,
//! tags (in order), source_path, provenance_agent, is_anchor, anchor_reason,
//! valid_until, meta.visibility and meta.team_id. `scope` and `idempotency`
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
    out.push(8);
    match &memory.valid_until {
        Some(t) => {
            out.push(1);
            out.extend_from_slice(&t.seconds.to_le_bytes());
            out.extend_from_slice(&t.nanos.to_le_bytes());
        }
        None => out.push(0),
    }
    out.push(9);
    out.extend_from_slice(&meta.visibility.to_le_bytes());
    string(&mut out, 10, &meta.team_id);
    out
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
mod tests {
    use super::create;
    use crate::pb::yadgar::common::v1::Meta;
    use crate::pb::yadgar::memory::v1::Memory;

    fn base() -> Memory {
        Memory {
            content: "c1".into(),
            tags: vec!["T1".into(), "T2".into()],
            ..Default::default()
        }
    }

    #[test]
    fn each_covered_field_changes_the_payload() {
        let b = create(&base());
        let variants: Vec<Memory> = vec![
            Memory {
                content: "c2".into(),
                ..base()
            },
            Memory {
                tags: vec!["T2".into(), "T1".into()],
                ..base()
            },
            Memory {
                tags: vec!["T1T2".into()],
                ..base()
            },
            Memory {
                source_path: Some(String::new()),
                ..base()
            },
            Memory {
                provenance_agent: Some("a".into()),
                ..base()
            },
            Memory {
                is_anchor: true,
                ..base()
            },
            Memory {
                anchor_reason: Some("r".into()),
                ..base()
            },
            Memory {
                valid_until: Some(prost_types::Timestamp {
                    seconds: 1,
                    nanos: 0,
                }),
                ..base()
            },
            Memory {
                meta: Some(Meta {
                    visibility: 1,
                    ..Default::default()
                }),
                ..base()
            },
            Memory {
                meta: Some(Meta {
                    team_id: "t1".into(),
                    ..Default::default()
                }),
                ..base()
            },
        ];
        for (i, v) in variants.iter().enumerate() {
            assert_ne!(create(v), b, "variant {i} must not share the base payload");
        }
    }

    #[test]
    fn ignored_meta_fields_do_not_change_the_payload() {
        let ignored = Memory {
            meta: Some(Meta {
                id: "yadgar:memory:x".into(),
                version: 9,
                created_at: Some(prost_types::Timestamp {
                    seconds: 5,
                    nanos: 0,
                }),
                ..Default::default()
            }),
            ..base()
        };
        assert_eq!(create(&ignored), create(&base()));
    }
}
