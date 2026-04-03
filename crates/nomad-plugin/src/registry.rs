use nomad_core::events::HookPoint;
use tracing::warn;

use crate::hooks::Plugin;

/// Registry that holds all loaded plugins and dispatches events to them.
pub struct PluginRegistry {
    plugins: Vec<Box<dyn Plugin>>,
}

impl PluginRegistry {
    pub fn new() -> Self {
        Self {
            plugins: Vec::new(),
        }
    }

    /// Register a plugin. Calls `on_init` and skips if it fails.
    pub async fn register(&mut self, mut plugin: Box<dyn Plugin>) {
        let name = plugin.name().to_string();
        match plugin.on_init().await {
            Ok(()) => {
                tracing::info!(name, "Plugin loaded");
                self.plugins.push(plugin);
            }
            Err(e) => {
                warn!(name, error = %e, "Plugin failed to initialize, skipping");
            }
        }
    }

    /// Dispatch a hook point to all plugins. Errors are logged but never
    /// block the caller — plugins must not interfere with critical operations.
    pub async fn dispatch(&self, hook: &HookPoint) {
        for plugin in &self.plugins {
            if let Err(e) = plugin.on_event(hook).await {
                warn!(
                    plugin = plugin.name(),
                    event = hook.event_type(),
                    error = %e,
                    "Plugin error during dispatch"
                );
            }
        }
    }

    /// Gracefully shut down all plugins.
    pub async fn shutdown(&self) {
        for plugin in &self.plugins {
            if let Err(e) = plugin.on_shutdown().await {
                warn!(
                    plugin = plugin.name(),
                    error = %e,
                    "Plugin error during shutdown"
                );
            }
        }
    }

    pub fn plugin_count(&self) -> usize {
        self.plugins.len()
    }
}

impl Default for PluginRegistry {
    fn default() -> Self {
        Self::new()
    }
}
