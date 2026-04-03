use async_trait::async_trait;
use nomad_core::events::HookPoint;

/// Trait that all plugins must implement.
#[async_trait]
pub trait Plugin: Send + Sync {
    /// Unique name for this plugin.
    fn name(&self) -> &str;

    /// Called once on startup. Return Err to prevent the plugin from loading.
    async fn on_init(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    /// Called on each hook point. Plugins should pattern-match and ignore
    /// hook points they don't care about.
    async fn on_event(&self, hook: &HookPoint) -> anyhow::Result<()>;

    /// Called on graceful shutdown.
    async fn on_shutdown(&self) -> anyhow::Result<()> {
        Ok(())
    }
}
