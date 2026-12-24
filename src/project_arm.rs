//! Whether the PROJECT read arm is on (ADR-1672, MO17 (a)).
//!
//! memory-db reads no membership table (D3). A PROJECT memory is readable by
//! the members of its project only because the gateway refuses a caller who
//! is not a member before the call reaches here. The gateway enforces that
//! only when its `projectValidation.mode` and `projectValidation.orgGrants`
//! are both `enforcing`; under `counting` it lets a non-member through and
//! counts it. So this module serves the arm only when its own chart states
//! both as `enforcing`, and otherwise a PROJECT memory reads as owner-only.
//!
//! **NO DEFAULT (ADR-0569).** Both variables are rendered by the chart from
//! required values. An absent, empty or unknown value refuses the boot, naming
//! the variable: a default here would be a guess about another module's
//! configuration, and the safe-looking guess (`counting`) would silently hide
//! every PROJECT memory from the people it was shared with.

/// The chart's `projectValidation.mode`.
pub const MODE: &str = "PROJECT_VALIDATION_MODE";
/// The chart's `projectValidation.orgGrants`.
pub const ORG_GRANTS: &str = "PROJECT_VALIDATION_ORG_GRANTS";

/// The PROJECT arm, on or off for the life of the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectArm {
    /// Both knobs state `enforcing`: a PROJECT memory reads inside its project.
    On,
    /// Either knob states `counting`: a PROJECT memory reads as owner-only.
    Off,
}

impl ProjectArm {
    pub fn is_on(self) -> bool {
        self == ProjectArm::On
    }

    /// Read both knobs. On only when BOTH state `enforcing`: membership alone
    /// does not admit an org-project reader whose team grant is unchecked.
    pub fn from_env(env: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let mode = enforcing(&env, MODE, "projectValidation.mode")?;
        let grants = enforcing(&env, ORG_GRANTS, "projectValidation.orgGrants")?;
        Ok(if mode && grants {
            ProjectArm::On
        } else {
            ProjectArm::Off
        })
    }
}

fn enforcing(
    env: &impl Fn(&str) -> Option<String>,
    key: &str,
    value: &str,
) -> Result<bool, String> {
    match env(key).as_deref() {
        Some("enforcing") => Ok(true),
        Some("counting") => Ok(false),
        Some(other) => Err(format!(
            "{key} is {other:?}; it must be \"counting\" or \"enforcing\". Set the chart's \
             `{value}` to what the gateway's own `{value}` states."
        )),
        None => Err(format!(
            "{key} is unset. memory-db has no default for it (ADR-0569): set the chart's \
             `{value}` to what the gateway's own `{value}` states."
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(
        mode: Option<&'static str>,
        grants: Option<&'static str>,
    ) -> impl Fn(&str) -> Option<String> {
        move |key| match key {
            MODE => mode.map(String::from),
            ORG_GRANTS => grants.map(String::from),
            _ => None,
        }
    }

    #[test]
    fn both_enforcing_turns_the_arm_on() {
        assert_eq!(
            ProjectArm::from_env(env(Some("enforcing"), Some("enforcing"))),
            Ok(ProjectArm::On)
        );
    }

    #[test]
    fn either_counting_turns_the_arm_off() {
        for (m, g) in [
            ("counting", "enforcing"),
            ("enforcing", "counting"),
            ("counting", "counting"),
        ] {
            assert_eq!(
                ProjectArm::from_env(env(Some(m), Some(g))),
                Ok(ProjectArm::Off),
                "{m} / {g}"
            );
        }
    }

    #[test]
    fn an_absent_knob_refuses_naming_the_variable() {
        let err = ProjectArm::from_env(env(None, Some("enforcing"))).unwrap_err();
        assert!(err.contains(MODE), "{err}");
        let err = ProjectArm::from_env(env(Some("enforcing"), None)).unwrap_err();
        assert!(err.contains(ORG_GRANTS), "{err}");
    }

    #[test]
    fn an_unknown_or_empty_value_refuses() {
        for bad in ["", "Enforcing", "on", "true"] {
            let err = ProjectArm::from_env(env(Some(bad), Some("enforcing"))).unwrap_err();
            assert!(err.contains(MODE), "{bad:?}: {err}");
        }
    }
}
