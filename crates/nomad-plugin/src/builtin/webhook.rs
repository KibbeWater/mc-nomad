use async_trait::async_trait;
use nomad_core::events::HookPoint;
use nomad_notify::webhook::{self, WebhookSender};

use crate::hooks::Plugin;

/// Built-in plugin that sends lifecycle events to a Discord webhook.
pub struct WebhookPlugin {
    sender: WebhookSender,
    notify_on: Vec<String>,
}

impl WebhookPlugin {
    pub fn new(webhook_url: String, notify_on: Vec<String>) -> Self {
        Self {
            sender: WebhookSender::new(webhook_url),
            notify_on,
        }
    }

    fn should_notify(&self, event_type: &str) -> bool {
        self.notify_on.is_empty() || self.notify_on.iter().any(|e| e == event_type)
    }
}

#[async_trait]
impl Plugin for WebhookPlugin {
    fn name(&self) -> &str {
        "discord_webhook"
    }

    async fn on_event(&self, hook: &HookPoint) -> anyhow::Result<()> {
        if !self.should_notify(hook.event_type()) {
            return Ok(());
        }

        let (title, description, color) = match hook {
            HookPoint::PreMigration { from, to } => (
                "Migration Starting",
                format!("Migrating from {from} to {to}"),
                webhook::COLOR_YELLOW,
            ),
            HookPoint::PostMigration { from, to } => (
                "Migration Complete",
                format!("Successfully migrated from {from} to {to}"),
                webhook::COLOR_GREEN,
            ),
            HookPoint::ServerStarted { node, pid } => (
                "Server Started",
                format!("Minecraft server started on {node} (PID: {pid})"),
                webhook::COLOR_GREEN,
            ),
            HookPoint::ServerStopped {
                node,
                exit_code,
                graceful,
            } => (
                "Server Stopped",
                format!(
                    "Server on {node} stopped (exit: {exit_code}, graceful: {graceful})"
                ),
                if *graceful {
                    webhook::COLOR_BLUE
                } else {
                    webhook::COLOR_RED
                },
            ),
            HookPoint::AgentConnected { hostname } => (
                "Agent Connected",
                format!("Agent {hostname} connected"),
                webhook::COLOR_GREEN,
            ),
            HookPoint::AgentDisconnected { hostname, graceful } => (
                "Agent Disconnected",
                format!(
                    "Agent {hostname} disconnected (graceful: {graceful})"
                ),
                if *graceful {
                    webhook::COLOR_YELLOW
                } else {
                    webhook::COLOR_RED
                },
            ),
            HookPoint::Unstable { reason } => (
                "UNSTABLE STATE",
                format!("System unstable — data may be stale: {reason}"),
                webhook::COLOR_RED,
            ),
            HookPoint::PostSync {
                bytes_transferred,
                duration_ms,
            } => (
                "Sync Complete",
                format!("Transferred {bytes_transferred} bytes in {duration_ms}ms"),
                webhook::COLOR_BLUE,
            ),
            _ => return Ok(()),
        };

        self.sender
            .send_discord_embed(title, &description, color)
            .await?;
        Ok(())
    }
}
