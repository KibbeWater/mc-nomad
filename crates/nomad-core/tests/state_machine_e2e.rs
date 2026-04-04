use nomad_core::state::{SystemState, Trigger};

#[test]
fn full_homelab_to_pc_and_back() {
    let mut state = SystemState::HomelabActive;

    // Agent connects → migration to PC
    state = state.transition(&Trigger::AgentConnected).unwrap();
    assert_eq!(state, SystemState::MigratingToPc);
    assert!(state.is_migrating());
    assert_eq!(state.active_node(), None);

    // Migration succeeds → PC active
    state = state.transition(&Trigger::MigrationSucceeded).unwrap();
    assert_eq!(state, SystemState::PcActive);
    assert!(state.is_stable());
    assert_eq!(state.active_node(), Some("pc"));

    // Agent disconnects → migration back to homelab
    state = state
        .transition(&Trigger::AgentDisconnected { graceful: true })
        .unwrap();
    assert_eq!(state, SystemState::MigratingToHomelab);

    // Migration succeeds → homelab active
    state = state.transition(&Trigger::MigrationSucceeded).unwrap();
    assert_eq!(state, SystemState::HomelabActive);
    assert!(state.is_stable());
    assert_eq!(state.active_node(), Some("homelab"));
}

#[test]
fn migration_failure_recovery_cycle() {
    let mut state = SystemState::HomelabActive;

    // Start migration
    state = state.transition(&Trigger::AgentConnected).unwrap();
    assert_eq!(state, SystemState::MigratingToPc);

    // Migration fails → back to homelab
    state = state
        .transition(&Trigger::MigrationFailed {
            reason: "server start timeout".into(),
        })
        .unwrap();
    assert_eq!(state, SystemState::HomelabActive);

    // Retry: agent connects again
    state = state.transition(&Trigger::AgentConnected).unwrap();
    assert_eq!(state, SystemState::MigratingToPc);

    // This time succeeds
    state = state.transition(&Trigger::MigrationSucceeded).unwrap();
    assert_eq!(state, SystemState::PcActive);
}

#[test]
fn sync_failure_to_unstable_to_recovery() {
    let mut state = SystemState::HomelabActive;

    // Start migration to PC
    state = state.transition(&Trigger::AgentConnected).unwrap();

    // Sync fails → unstable
    state = state
        .transition(&Trigger::SyncFailed {
            reason: "rsync error code 23".into(),
        })
        .unwrap();
    assert_eq!(state, SystemState::Unstable);
    assert!(!state.is_stable());
    assert!(!state.is_migrating());
    assert_eq!(state.active_node(), Some("homelab"));

    // Re-sync resolves → homelab active
    state = state.transition(&Trigger::SyncResolved).unwrap();
    assert_eq!(state, SystemState::HomelabActive);
}

#[test]
fn unstable_recovery_via_agent_reconnect() {
    let mut state = SystemState::HomelabActive;

    // Get to unstable
    state = state.transition(&Trigger::AgentConnected).unwrap();
    state = state
        .transition(&Trigger::SyncFailed {
            reason: "rsync timeout".into(),
        })
        .unwrap();
    assert_eq!(state, SystemState::Unstable);

    // Agent reconnects → triggers fresh migration attempt
    state = state.transition(&Trigger::AgentConnected).unwrap();
    assert_eq!(state, SystemState::MigratingToPc);

    // This time succeeds
    state = state.transition(&Trigger::MigrationSucceeded).unwrap();
    assert_eq!(state, SystemState::PcActive);
}

#[test]
fn multiple_agent_connect_disconnect_cycles() {
    let mut state = SystemState::HomelabActive;

    for _ in 0..5 {
        // Full cycle
        state = state.transition(&Trigger::AgentConnected).unwrap();
        state = state.transition(&Trigger::MigrationSucceeded).unwrap();
        assert_eq!(state, SystemState::PcActive);

        state = state
            .transition(&Trigger::AgentDisconnected { graceful: false })
            .unwrap();
        state = state.transition(&Trigger::MigrationSucceeded).unwrap();
        assert_eq!(state, SystemState::HomelabActive);
    }
}

#[test]
fn agent_disconnect_during_migration_aborts_to_homelab() {
    let mut state = SystemState::HomelabActive;

    state = state.transition(&Trigger::AgentConnected).unwrap();
    assert_eq!(state, SystemState::MigratingToPc);

    // Agent disconnects mid-migration
    state = state
        .transition(&Trigger::AgentDisconnected { graceful: false })
        .unwrap();
    assert_eq!(state, SystemState::HomelabActive);
}

#[test]
fn reset_from_any_state_recovers() {
    let states = [
        SystemState::HomelabActive,
        SystemState::MigratingToPc,
        SystemState::PcActive,
        SystemState::MigratingToHomelab,
        SystemState::Unstable,
    ];

    for state in states {
        let new_state = state.transition(&Trigger::Reset).unwrap();
        assert_eq!(
            new_state,
            SystemState::HomelabActive,
            "Reset from {:?} should go to HomelabActive",
            state
        );
    }
}

#[test]
fn migration_to_homelab_sync_failure() {
    let mut state = SystemState::PcActive;

    // Agent disconnects → migrating to homelab
    state = state
        .transition(&Trigger::AgentDisconnected { graceful: true })
        .unwrap();
    assert_eq!(state, SystemState::MigratingToHomelab);

    // Sync fails during homelab migration → unstable
    state = state
        .transition(&Trigger::SyncFailed {
            reason: "pc unreachable".into(),
        })
        .unwrap();
    assert_eq!(state, SystemState::Unstable);
}

#[test]
fn invalid_transitions_produce_none() {
    // Can't migrate-succeed from homelab (not migrating)
    assert!(SystemState::HomelabActive
        .transition(&Trigger::MigrationSucceeded)
        .is_none());

    // Can't connect agent when PC is active
    assert!(SystemState::PcActive
        .transition(&Trigger::AgentConnected)
        .is_none());

    // Can't sync-resolve when not unstable
    assert!(SystemState::HomelabActive
        .transition(&Trigger::SyncResolved)
        .is_none());

    // Can't sync-fail from stable states
    assert!(SystemState::HomelabActive
        .transition(&Trigger::SyncFailed {
            reason: "x".into()
        })
        .is_none());
    assert!(SystemState::PcActive
        .transition(&Trigger::SyncFailed {
            reason: "x".into()
        })
        .is_none());
}
