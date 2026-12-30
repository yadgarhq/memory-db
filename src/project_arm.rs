//! Whether the PROJECT read arm is on (ADR-1672, MO17 (a), ADR-1785).
//!
//! memory-db reads no membership table (D3). A PROJECT memory is readable by
//! the members of its project only because the gateway refuses a caller who
//! is not a member before the call reaches here. Project validation always
//! enforces since gateway 0.17.0 (ADR-1785), so the one knob left is the
//! gateway's `projectValidation.orgGrants`: it decides whether the gateway
//! checks the team grant of an org-project reader. This module serves the arm
//! only when its own chart states `orgGrants` as `enforcing`; under `counting`
//! a PROJECT memory reads as owner-only.
//!
//! `projectValidation.mode` is gone (yaadgaar #1170, ADR-1894). The binary
//! does not read `PROJECT_VALIDATION_MODE`: a stale pod that still sets it
//! boots, and the value changes nothing.
//!
//! **NO DEFAULT (ADR-0569).** The variable is rendered by the chart from a
//! required value. An absent, empty or unknown value refuses the boot, naming
//! the variable: a default here would be a guess about another module's
//! configuration, and the safe-looking guess (`counting`) would silently hide
//! every PROJECT memory from the people it was shared with.

/// The chart's `projectValidation.orgGrants`.
pub const ORG_GRANTS: &str = "PROJECT_VALIDATION_ORG_GRANTS";

/// The PROJECT arm, on or off for the life of the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectArm {
    /// `orgGrants` states `enforcing`: a PROJECT memory reads inside its project.
    On,
    /// `orgGrants` states `counting`: a PROJECT memory reads as owner-only.
    Off,
}

impl ProjectArm {
    pub fn is_on(self) -> bool {
        self == ProjectArm::On
    }

    /// Read the knob. On only when it states `enforcing`: membership alone
    /// does not admit an org-project reader whose team grant is unchecked.
    pub fn from_env(env: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        Ok(match env(ORG_GRANTS).as_deref() {
            Some("enforcing") => ProjectArm::On,
            Some("counting") => ProjectArm::Off,
            Some(other) => {
                return Err(format!(
                    "{ORG_GRANTS} is {other:?}; it must be \"counting\" or \"enforcing\". Set \
                     the chart's `projectValidation.orgGrants` to what the gateway's own \
                     `projectValidation.orgGrants` states."
                ));
            }
            None => {
                return Err(format!(
                    "{ORG_GRANTS} is unset. memory-db has no default for it (ADR-0569): set the \
                     chart's `projectValidation.orgGrants` to what the gateway's own \
                     `projectValidation.orgGrants` states."
                ));
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A stale `PROJECT_VALIDATION_MODE` is part of the environment on purpose:
    /// the binary must not read it.
    fn env(
        mode: Option<&'static str>,
        grants: Option<&'static str>,
    ) -> impl Fn(&str) -> Option<String> {
        move |key| match key {
            "PROJECT_VALIDATION_MODE" => mode.map(String::from),
            ORG_GRANTS => grants.map(String::from),
            _ => None,
        }
    }

    #[test]
    fn org_grants_enforcing_alone_turns_the_arm_on() {
        assert_eq!(
            ProjectArm::from_env(env(None, Some("enforcing"))),
            Ok(ProjectArm::On)
        );
    }

    #[test]
    fn org_grants_counting_turns_the_arm_off() {
        assert_eq!(
            ProjectArm::from_env(env(None, Some("counting"))),
            Ok(ProjectArm::Off)
        );
    }

    #[test]
    fn a_stale_mode_variable_changes_nothing() {
        for mode in ["counting", "enforcing", "", "garbage"] {
            assert_eq!(
                ProjectArm::from_env(env(Some(mode), Some("enforcing"))),
                Ok(ProjectArm::On),
                "mode {mode:?}"
            );
            assert_eq!(
                ProjectArm::from_env(env(Some(mode), Some("counting"))),
                Ok(ProjectArm::Off),
                "mode {mode:?}"
            );
        }
    }

    #[test]
    fn an_absent_org_grants_refuses_naming_the_variable() {
        let err = ProjectArm::from_env(env(Some("enforcing"), None)).unwrap_err();
        assert!(err.contains(ORG_GRANTS), "{err}");
        assert!(!err.contains("MODE"), "{err}");
    }

    #[test]
    fn an_unknown_or_empty_value_refuses() {
        for bad in ["", "Enforcing", "on", "true"] {
            let err = ProjectArm::from_env(env(None, Some(bad))).unwrap_err();
            assert!(err.contains(ORG_GRANTS), "{bad:?}: {err}");
        }
    }
}
