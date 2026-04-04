use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use nomad_core::events::HookPoint;
use nomad_core::state::SystemState;
use nomad_plugin::hooks::Plugin;
use nomad_plugin::registry::PluginRegistry;

struct CountingPlugin {
    name: String,
    init_count: Arc<AtomicU32>,
    event_count: Arc<AtomicU32>,
    shutdown_count: Arc<AtomicU32>,
}

impl CountingPlugin {
    fn new(name: &str) -> (Self, Arc<AtomicU32>, Arc<AtomicU32>, Arc<AtomicU32>) {
        let init = Arc::new(AtomicU32::new(0));
        let event = Arc::new(AtomicU32::new(0));
        let shutdown = Arc::new(AtomicU32::new(0));
        (
            Self {
                name: name.to_string(),
                init_count: init.clone(),
                event_count: event.clone(),
                shutdown_count: shutdown.clone(),
            },
            init,
            event,
            shutdown,
        )
    }
}

#[async_trait]
impl Plugin for CountingPlugin {
    fn name(&self) -> &str {
        &self.name
    }

    async fn on_init(&mut self) -> anyhow::Result<()> {
        self.init_count.fetch_add(1, Ordering::Relaxed);
        Ok(())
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

struct FailInitPlugin;

#[async_trait]
impl Plugin for FailInitPlugin {
    fn name(&self) -> &str {
        "fail-init"
    }
    async fn on_init(&mut self) -> anyhow::Result<()> {
        Err(anyhow::anyhow!("init failed"))
    }
    async fn on_event(&self, _hook: &HookPoint) -> anyhow::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn full_plugin_lifecycle() {
    let mut registry = PluginRegistry::new();
    let (plugin, init_count, event_count, shutdown_count) = CountingPlugin::new("lifecycle");

    // Register
    registry.register(Box::new(plugin)).await;
    assert_eq!(registry.plugin_count(), 1);
    assert_eq!(init_count.load(Ordering::Relaxed), 1);

    // Dispatch events
    let hooks = vec![
        HookPoint::AgentConnected {
            hostname: "pc".into(),
        },
        HookPoint::PreMigration {
            from: SystemState::HomelabActive,
            to: SystemState::PcActive,
        },
        HookPoint::PostSync {
            bytes_transferred: 1000,
            duration_ms: 500,
        },
    ];

    for hook in &hooks {
        registry.dispatch(hook).await;
    }
    assert_eq!(event_count.load(Ordering::Relaxed), 3);

    // Shutdown
    registry.shutdown().await;
    assert_eq!(shutdown_count.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn multiple_plugins_receive_events() {
    let mut registry = PluginRegistry::new();
    let (p1, _, events1, _) = CountingPlugin::new("p1");
    let (p2, _, events2, _) = CountingPlugin::new("p2");
    let (p3, _, events3, _) = CountingPlugin::new("p3");

    registry.register(Box::new(p1)).await;
    registry.register(Box::new(p2)).await;
    registry.register(Box::new(p3)).await;
    assert_eq!(registry.plugin_count(), 3);

    let hook = HookPoint::StateChanged {
        old: SystemState::HomelabActive,
        new: SystemState::MigratingToPc,
    };
    registry.dispatch(&hook).await;

    assert_eq!(events1.load(Ordering::Relaxed), 1);
    assert_eq!(events2.load(Ordering::Relaxed), 1);
    assert_eq!(events3.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn failing_plugin_skipped_on_init() {
    let mut registry = PluginRegistry::new();
    registry.register(Box::new(FailInitPlugin)).await;
    assert_eq!(registry.plugin_count(), 0);
}

#[tokio::test]
async fn mixed_plugins_only_successful_registered() {
    let mut registry = PluginRegistry::new();
    let (good, _, events, _) = CountingPlugin::new("good");

    registry.register(Box::new(FailInitPlugin)).await;
    registry.register(Box::new(good)).await;
    assert_eq!(registry.plugin_count(), 1);

    let hook = HookPoint::AgentConnected {
        hostname: "test".into(),
    };
    registry.dispatch(&hook).await;
    assert_eq!(events.load(Ordering::Relaxed), 1);
}
