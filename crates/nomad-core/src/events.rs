use crate::state::SystemState;

/// Hook points that plugins can subscribe to.
#[derive(Debug, Clone)]
pub enum HookPoint {
    PreMigration {
        from: SystemState,
        to: SystemState,
    },
    PostMigration {
        from: SystemState,
        to: SystemState,
    },
    PostSync {
        bytes_transferred: u64,
        duration_ms: u64,
    },
    ServerStarted {
        node: String,
        pid: u32,
    },
    ServerStopped {
        node: String,
        exit_code: i32,
        graceful: bool,
    },
    StateChanged {
        old: SystemState,
        new: SystemState,
    },
    AgentConnected {
        hostname: String,
    },
    AgentDisconnected {
        hostname: String,
        graceful: bool,
    },
    AgentHeartbeat {
        hostname: String,
        player_count: Option<u32>,
    },
    Unstable {
        reason: String,
    },
    RecoveryStarted {
        from: SystemState,
    },
    LinkSpeedMeasured {
        bandwidth_bps: u64,
        latency_us: u64,
    },
}

impl HookPoint {
    pub fn event_type(&self) -> &'static str {
        match self {
            Self::PreMigration { .. } => "pre_migration",
            Self::PostMigration { .. } => "post_migration",
            Self::PostSync { .. } => "post_sync",
            Self::ServerStarted { .. } => "server_started",
            Self::ServerStopped { .. } => "server_stopped",
            Self::StateChanged { .. } => "state_changed",
            Self::AgentConnected { .. } => "agent_connected",
            Self::AgentDisconnected { .. } => "agent_disconnected",
            Self::AgentHeartbeat { .. } => "agent_heartbeat",
            Self::Unstable { .. } => "unstable",
            Self::RecoveryStarted { .. } => "recovery_started",
            Self::LinkSpeedMeasured { .. } => "link_speed_measured",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::SystemState;

    #[test]
    fn event_type_strings() {
        let cases: Vec<(HookPoint, &str)> = vec![
            (HookPoint::PreMigration { from: SystemState::HomelabActive, to: SystemState::PcActive }, "pre_migration"),
            (HookPoint::PostMigration { from: SystemState::HomelabActive, to: SystemState::PcActive }, "post_migration"),
            (HookPoint::PostSync { bytes_transferred: 0, duration_ms: 0 }, "post_sync"),
            (HookPoint::ServerStarted { node: "homelab".into(), pid: 1 }, "server_started"),
            (HookPoint::ServerStopped { node: "homelab".into(), exit_code: 0, graceful: true }, "server_stopped"),
            (HookPoint::StateChanged { old: SystemState::HomelabActive, new: SystemState::PcActive }, "state_changed"),
            (HookPoint::AgentConnected { hostname: "pc".into() }, "agent_connected"),
            (HookPoint::AgentDisconnected { hostname: "pc".into(), graceful: true }, "agent_disconnected"),
            (HookPoint::AgentHeartbeat { hostname: "pc".into(), player_count: Some(5) }, "agent_heartbeat"),
            (HookPoint::Unstable { reason: "sync failed".into() }, "unstable"),
            (HookPoint::RecoveryStarted { from: SystemState::Unstable }, "recovery_started"),
            (HookPoint::LinkSpeedMeasured { bandwidth_bps: 1000, latency_us: 100 }, "link_speed_measured"),
        ];

        for (hook, expected) in cases {
            assert_eq!(hook.event_type(), expected, "Failed for {:?}", hook);
        }
    }
}
