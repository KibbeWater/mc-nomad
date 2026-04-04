use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemState {
    #[default]
    HomelabActive,
    MigratingToPc,
    PcActive,
    MigratingToHomelab,
    /// Homelab MC IS running, but world data may be stale (rsync failed).
    /// Resolvable via re-sync, CLI reset, or agent reconnect.
    #[serde(alias = "degraded")]
    Unstable,
}

#[derive(Debug, Clone)]
pub enum Trigger {
    AgentConnected,
    AgentDisconnected { graceful: bool },
    MigrationSucceeded,
    MigrationFailed { reason: String },
    /// rsync specifically failed — data integrity concern.
    SyncFailed { reason: String },
    /// Sync issue resolved (re-sync succeeded or CLI acknowledged).
    SyncResolved,
    /// Force recovery to HomelabActive from any state.
    Reset,
}

impl SystemState {
    /// Returns the new state for a given trigger, or `None` if the transition is invalid.
    pub fn transition(&self, trigger: &Trigger) -> Option<SystemState> {
        match (self, trigger) {
            // Normal flow
            (Self::HomelabActive, Trigger::AgentConnected) => Some(Self::MigratingToPc),
            (Self::MigratingToPc, Trigger::MigrationSucceeded) => Some(Self::PcActive),
            (Self::PcActive, Trigger::AgentDisconnected { .. }) => Some(Self::MigratingToHomelab),
            (Self::MigratingToHomelab, Trigger::MigrationSucceeded) => Some(Self::HomelabActive),

            // Non-sync failures → HomelabActive (auto-recover)
            (Self::MigratingToPc, Trigger::MigrationFailed { .. }) => Some(Self::HomelabActive),
            (Self::MigratingToHomelab, Trigger::MigrationFailed { .. }) => Some(Self::HomelabActive),

            // Sync failures → Unstable (server running but data may be stale)
            (Self::MigratingToPc, Trigger::SyncFailed { .. }) => Some(Self::Unstable),
            (Self::MigratingToHomelab, Trigger::SyncFailed { .. }) => Some(Self::Unstable),

            // Agent disconnect during migration → abort, recover
            (Self::MigratingToPc, Trigger::AgentDisconnected { .. }) => Some(Self::HomelabActive),

            // Unstable recovery
            (Self::Unstable, Trigger::SyncResolved) => Some(Self::HomelabActive),
            (Self::Unstable, Trigger::AgentConnected) => Some(Self::MigratingToPc),

            // Reset from any state
            (_, Trigger::Reset) => Some(Self::HomelabActive),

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
            Self::HomelabActive | Self::Unstable => Some("homelab"),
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
            Self::Unstable => write!(f, "UNSTABLE"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normal_full_cycle() {
        let mut state = SystemState::HomelabActive;
        state = state.transition(&Trigger::AgentConnected).unwrap();
        assert_eq!(state, SystemState::MigratingToPc);
        state = state.transition(&Trigger::MigrationSucceeded).unwrap();
        assert_eq!(state, SystemState::PcActive);
        state = state.transition(&Trigger::AgentDisconnected { graceful: true }).unwrap();
        assert_eq!(state, SystemState::MigratingToHomelab);
        state = state.transition(&Trigger::MigrationSucceeded).unwrap();
        assert_eq!(state, SystemState::HomelabActive);
    }

    #[test]
    fn migration_failed_recovers_to_homelab() {
        let state = SystemState::MigratingToPc;
        assert_eq!(
            state.transition(&Trigger::MigrationFailed { reason: "timeout".into() }),
            Some(SystemState::HomelabActive)
        );

        let state = SystemState::MigratingToHomelab;
        assert_eq!(
            state.transition(&Trigger::MigrationFailed { reason: "start failed".into() }),
            Some(SystemState::HomelabActive)
        );
    }

    #[test]
    fn sync_failed_enters_unstable() {
        let state = SystemState::MigratingToPc;
        assert_eq!(
            state.transition(&Trigger::SyncFailed { reason: "rsync error".into() }),
            Some(SystemState::Unstable)
        );

        let state = SystemState::MigratingToHomelab;
        assert_eq!(
            state.transition(&Trigger::SyncFailed { reason: "pc unreachable".into() }),
            Some(SystemState::Unstable)
        );
    }

    #[test]
    fn unstable_recovery_paths() {
        let state = SystemState::Unstable;

        // Re-sync resolves
        assert_eq!(state.transition(&Trigger::SyncResolved), Some(SystemState::HomelabActive));

        // Agent reconnect triggers fresh migration
        assert_eq!(state.transition(&Trigger::AgentConnected), Some(SystemState::MigratingToPc));
    }

    #[test]
    fn agent_disconnect_during_migration_aborts() {
        let state = SystemState::MigratingToPc;
        assert_eq!(
            state.transition(&Trigger::AgentDisconnected { graceful: false }),
            Some(SystemState::HomelabActive)
        );
    }

    #[test]
    fn reset_from_every_state() {
        for state in [
            SystemState::HomelabActive,
            SystemState::MigratingToPc,
            SystemState::PcActive,
            SystemState::MigratingToHomelab,
            SystemState::Unstable,
        ] {
            assert_eq!(state.transition(&Trigger::Reset), Some(SystemState::HomelabActive));
        }
    }

    #[test]
    fn invalid_transitions_return_none() {
        assert_eq!(SystemState::HomelabActive.transition(&Trigger::MigrationSucceeded), None);
        assert_eq!(SystemState::PcActive.transition(&Trigger::AgentConnected), None);
        assert_eq!(SystemState::PcActive.transition(&Trigger::MigrationSucceeded), None);
    }

    #[test]
    fn degraded_deserializes_as_unstable() {
        let json = r#""degraded""#;
        let state: SystemState = serde_json::from_str(json).unwrap();
        assert_eq!(state, SystemState::Unstable);
    }

    #[test]
    fn display_format() {
        assert_eq!(SystemState::HomelabActive.to_string(), "HOMELAB_ACTIVE");
        assert_eq!(SystemState::MigratingToPc.to_string(), "MIGRATING_TO_PC");
        assert_eq!(SystemState::PcActive.to_string(), "PC_ACTIVE");
        assert_eq!(SystemState::MigratingToHomelab.to_string(), "MIGRATING_TO_HOMELAB");
        assert_eq!(SystemState::Unstable.to_string(), "UNSTABLE");
    }

    #[test]
    fn is_migrating_variants() {
        assert!(!SystemState::HomelabActive.is_migrating());
        assert!(SystemState::MigratingToPc.is_migrating());
        assert!(!SystemState::PcActive.is_migrating());
        assert!(SystemState::MigratingToHomelab.is_migrating());
        assert!(!SystemState::Unstable.is_migrating());
    }

    #[test]
    fn is_stable_variants() {
        assert!(SystemState::HomelabActive.is_stable());
        assert!(!SystemState::MigratingToPc.is_stable());
        assert!(SystemState::PcActive.is_stable());
        assert!(!SystemState::MigratingToHomelab.is_stable());
        assert!(!SystemState::Unstable.is_stable());
    }

    #[test]
    fn active_node_mapping() {
        assert_eq!(SystemState::HomelabActive.active_node(), Some("homelab"));
        assert_eq!(SystemState::MigratingToPc.active_node(), None);
        assert_eq!(SystemState::PcActive.active_node(), Some("pc"));
        assert_eq!(SystemState::MigratingToHomelab.active_node(), None);
        assert_eq!(SystemState::Unstable.active_node(), Some("homelab"));
    }

    #[test]
    fn serde_roundtrip_all_variants() {
        for state in [
            SystemState::HomelabActive,
            SystemState::MigratingToPc,
            SystemState::PcActive,
            SystemState::MigratingToHomelab,
            SystemState::Unstable,
        ] {
            let json = serde_json::to_string(&state).unwrap();
            let deserialized: SystemState = serde_json::from_str(&json).unwrap();
            assert_eq!(state, deserialized);
        }
    }

    #[test]
    fn default_is_homelab_active() {
        assert_eq!(SystemState::default(), SystemState::HomelabActive);
    }
}
