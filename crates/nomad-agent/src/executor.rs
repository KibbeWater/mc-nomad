use nomad_core::config::AgentNodeConfig;
use nomad_process::manager::McProcessManager;

/// The executor runs commands received from the coordinator.
pub struct Executor {
    process_manager: McProcessManager,
}

impl Executor {
    pub fn new(config: &AgentNodeConfig) -> Self {
        Self {
            process_manager: McProcessManager::new(
                config.minecraft.server_dir.clone(),
                config.minecraft.start_command.clone(),
            ),
        }
    }

    pub fn process_manager(&mut self) -> &mut McProcessManager {
        &mut self.process_manager
    }
}
