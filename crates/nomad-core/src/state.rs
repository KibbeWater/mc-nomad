use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemState {
    HomelabActive,
    MigratingToPc,
    PcActive,
    MigratingToHomelab,
    Degraded,
}

impl Default for SystemState {
    fn default() -> Self {
        Self::HomelabActive
    }
}

#[derive(Debug, Clone)]
pub enum Trigger {
    AgentConnected,
    AgentDisconnected { graceful: bool },
    MigrationSucceeded,
    MigrationFailed { reason: String },
    ManualOverride { target: SystemState },
}

impl SystemState {
    /// Returns the new state for a given trigger, or `None` if the transition is invalid.
    pub fn transition(&self, trigger: &Trigger) -> Option<SystemState> {
        match (self, trigger) {
            (Self::HomelabActive, Trigger::AgentConnected) => Some(Self::MigratingToPc),
            (Self::MigratingToPc, Trigger::MigrationSucceeded) => Some(Self::PcActive),
            (Self::MigratingToPc, Trigger::MigrationFailed { .. }) => Some(Self::Degraded),
            (Self::PcActive, Trigger::AgentDisconnected { .. }) => Some(Self::MigratingToHomelab),
            (Self::MigratingToHomelab, Trigger::MigrationSucceeded) => Some(Self::HomelabActive),
            (Self::MigratingToHomelab, Trigger::MigrationFailed { .. }) => Some(Self::Degraded),
            (Self::Degraded, Trigger::ManualOverride { target }) => Some(*target),
            _ => None,
        }
    }

    pub fn is_migrating(&self) -> bool {
        matches!(self, Self::MigratingToPc | Self::MigratingToHomelab)
    }

    pub fn is_stable(&self) -> bool {
        matches!(self, Self::HomelabActive | Self::PcActive)
    }

    pub fn active_node(&self) -> Option<&'static str> {
        match self {
            Self::HomelabActive => Some("homelab"),
            Self::PcActive => Some("pc"),
            _ => None,
        }
    }
}

impl std::fmt::Display for SystemState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HomelabActive => write!(f, "HOMELAB_ACTIVE"),
            Self::MigratingToPc => write!(f, "MIGRATING_TO_PC"),
            Self::PcActive => write!(f, "PC_ACTIVE"),
            Self::MigratingToHomelab => write!(f, "MIGRATING_TO_HOMELAB"),
            Self::Degraded => write!(f, "DEGRADED"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn homelab_active_agent_connects() {
        let state = SystemState::HomelabActive;
        assert_eq!(
            state.transition(&Trigger::AgentConnected),
            Some(SystemState::MigratingToPc)
        );
    }

    #[test]
    fn migrating_to_pc_succeeds() {
        let state = SystemState::MigratingToPc;
        assert_eq!(
            state.transition(&Trigger::MigrationSucceeded),
            Some(SystemState::PcActive)
        );
    }

    #[test]
    fn migrating_to_pc_fails() {
        let state = SystemState::MigratingToPc;
        assert_eq!(
            state.transition(&Trigger::MigrationFailed {
                reason: "sync failed".into()
            }),
            Some(SystemState::Degraded)
        );
    }

    #[test]
    fn pc_active_agent_disconnects() {
        let state = SystemState::PcActive;
        assert_eq!(
            state.transition(&Trigger::AgentDisconnected { graceful: true }),
            Some(SystemState::MigratingToHomelab)
        );
    }

    #[test]
    fn migrating_to_homelab_succeeds() {
        let state = SystemState::MigratingToHomelab;
        assert_eq!(
            state.transition(&Trigger::MigrationSucceeded),
            Some(SystemState::HomelabActive)
        );
    }

    #[test]
    fn degraded_manual_override() {
        let state = SystemState::Degraded;
        assert_eq!(
            state.transition(&Trigger::ManualOverride {
                target: SystemState::HomelabActive
            }),
            Some(SystemState::HomelabActive)
        );
    }

    #[test]
    fn invalid_transition_returns_none() {
        let state = SystemState::HomelabActive;
        assert_eq!(state.transition(&Trigger::MigrationSucceeded), None);
    }

    #[test]
    fn full_cycle() {
        let mut state = SystemState::HomelabActive;

        state = state.transition(&Trigger::AgentConnected).unwrap();
        assert_eq!(state, SystemState::MigratingToPc);

        state = state.transition(&Trigger::MigrationSucceeded).unwrap();
        assert_eq!(state, SystemState::PcActive);

        state = state
            .transition(&Trigger::AgentDisconnected { graceful: true })
            .unwrap();
        assert_eq!(state, SystemState::MigratingToHomelab);

        state = state.transition(&Trigger::MigrationSucceeded).unwrap();
        assert_eq!(state, SystemState::HomelabActive);
    }
}
