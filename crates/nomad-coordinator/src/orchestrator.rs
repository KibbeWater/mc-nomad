use nomad_core::config::CoordinatorConfig;
use nomad_core::state::SystemState;

/// Shared coordinator state protected by RwLock.
pub struct CoordinatorState {
    pub system_state: SystemState,
    pub agent_connected: bool,
    pub agent_hostname: Option<String>,
    pub config: CoordinatorConfig,
}

impl std::fmt::Display for CoordinatorState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "state={}, agent={}",
            self.system_state,
            if self.agent_connected {
                self.agent_hostname.as_deref().unwrap_or("connected")
            } else {
                "disconnected"
            }
        )
    }
}
