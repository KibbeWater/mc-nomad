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
