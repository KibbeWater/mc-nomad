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

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Arc;

    struct TestPlugin {
        name: String,
        event_count: Arc<AtomicU32>,
        shutdown_count: Arc<AtomicU32>,
    }

    impl TestPlugin {
        fn new(name: &str) -> (Self, Arc<AtomicU32>, Arc<AtomicU32>) {
            let event_count = Arc::new(AtomicU32::new(0));
            let shutdown_count = Arc::new(AtomicU32::new(0));
            (
                Self {
                    name: name.to_string(),
                    event_count: event_count.clone(),
                    shutdown_count: shutdown_count.clone(),
                },
                event_count,
                shutdown_count,
            )
        }
    }

    #[async_trait]
    impl Plugin for TestPlugin {
        fn name(&self) -> &str {
            &self.name
        }
        async fn on_event(&self, _hook: &HookPoint) -> anyhow::Result<()> {
            self.event_count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        async fn on_shutdown(&self) -> anyhow::Result<()> {
            self.shutdown_count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    struct FailingPlugin;

    #[async_trait]
    impl Plugin for FailingPlugin {
        fn name(&self) -> &str {
            "failing"
        }
        async fn on_init(&mut self) -> anyhow::Result<()> {
            Err(anyhow::anyhow!("init failed"))
        }
        async fn on_event(&self, _hook: &HookPoint) -> anyhow::Result<()> {
            Ok(())
        }
    }

    struct ErrorPlugin;

    #[async_trait]
    impl Plugin for ErrorPlugin {
        fn name(&self) -> &str {
            "error-plugin"
        }
        async fn on_event(&self, _hook: &HookPoint) -> anyhow::Result<()> {
            Err(anyhow::anyhow!("event error"))
        }
    }

    #[tokio::test]
    async fn new_registry_empty() {
        let registry = PluginRegistry::new();
        assert_eq!(registry.plugin_count(), 0);
    }

    #[tokio::test]
    async fn default_registry_empty() {
        let registry = PluginRegistry::default();
        assert_eq!(registry.plugin_count(), 0);
    }

    #[tokio::test]
    async fn register_successful_plugin() {
        let mut registry = PluginRegistry::new();
        let (plugin, event_count, _) = TestPlugin::new("test");
        registry.register(Box::new(plugin)).await;
        assert_eq!(registry.plugin_count(), 1);

        let hook = HookPoint::AgentConnected { hostname: "pc".into() };
        registry.dispatch(&hook).await;
        assert_eq!(event_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn register_failing_plugin() {
        let mut registry = PluginRegistry::new();
        registry.register(Box::new(FailingPlugin)).await;
        assert_eq!(registry.plugin_count(), 0);
    }

    #[tokio::test]
    async fn dispatch_to_multiple() {
        let mut registry = PluginRegistry::new();
        let (p1, count1, _) = TestPlugin::new("p1");
        let (p2, count2, _) = TestPlugin::new("p2");
        let (p3, count3, _) = TestPlugin::new("p3");
        registry.register(Box::new(p1)).await;
        registry.register(Box::new(p2)).await;
        registry.register(Box::new(p3)).await;
        assert_eq!(registry.plugin_count(), 3);

        let hook = HookPoint::AgentConnected { hostname: "pc".into() };
        registry.dispatch(&hook).await;

        assert_eq!(count1.load(Ordering::Relaxed), 1);
        assert_eq!(count2.load(Ordering::Relaxed), 1);
        assert_eq!(count3.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn dispatch_error_non_blocking() {
        let mut registry = PluginRegistry::new();
        let (good_plugin, good_count, _) = TestPlugin::new("good");
        registry.register(Box::new(ErrorPlugin)).await;
        registry.register(Box::new(good_plugin)).await;
        assert_eq!(registry.plugin_count(), 2);

        let hook = HookPoint::AgentConnected { hostname: "pc".into() };
        registry.dispatch(&hook).await;
        // The good plugin should still receive the event despite error plugin failing
        assert_eq!(good_count.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn shutdown_all_plugins() {
        let mut registry = PluginRegistry::new();
        let (p1, _, shutdown1) = TestPlugin::new("p1");
        let (p2, _, shutdown2) = TestPlugin::new("p2");
        registry.register(Box::new(p1)).await;
        registry.register(Box::new(p2)).await;

        registry.shutdown().await;
        assert_eq!(shutdown1.load(Ordering::Relaxed), 1);
        assert_eq!(shutdown2.load(Ordering::Relaxed), 1);
    }
}
