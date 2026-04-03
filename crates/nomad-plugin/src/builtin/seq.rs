use async_trait::async_trait;
use nomad_core::events::HookPoint;
use nomad_notify::seq::{ClevEvent, SeqClient};

use crate::hooks::Plugin;

/// Built-in plugin that forwards lifecycle events to Datalust Seq.
pub struct SeqPlugin {
    client: SeqClient,
}

impl SeqPlugin {
    pub fn new(endpoint: String, api_key: Option<String>) -> Self {
        Self {
            client: SeqClient::new(endpoint, api_key),
        }
    }
}

#[async_trait]
impl Plugin for SeqPlugin {
    fn name(&self) -> &str {
        "seq"
    }

    async fn on_event(&self, hook: &HookPoint) -> anyhow::Result<()> {
        let event = match hook {
            HookPoint::StateChanged { old, new } => ClevEvent::new(
                "State changed from {OldState} to {NewState}",
                "Information",
            )
            .with_property("OldState", old.to_string())
            .with_property("NewState", new.to_string()),

            HookPoint::PostMigration { from, to } => ClevEvent::new(
                "Migration completed: {From} → {To}",
                "Information",
            )
            .with_property("From", from.to_string())
            .with_property("To", to.to_string()),

            HookPoint::Unstable { reason } => ClevEvent::new(
                "System UNSTABLE — data may be stale: {Reason}",
                "Error",
            )
            .with_property("Reason", reason.clone()),

            HookPoint::ServerStarted { node, pid } => ClevEvent::new(
                "Server started on {Node} (PID: {Pid})",
                "Information",
            )
            .with_property("Node", node.clone())
            .with_property("Pid", serde_json::Value::Number((*pid).into())),

            HookPoint::ServerStopped {
                node,
                exit_code,
                graceful,
            } => ClevEvent::new(
                "Server stopped on {Node} (exit: {ExitCode}, graceful: {Graceful})",
                if *graceful { "Information" } else { "Warning" },
            )
            .with_property("Node", node.clone())
            .with_property("ExitCode", serde_json::Value::Number((*exit_code).into()))
            .with_property("Graceful", serde_json::Value::Bool(*graceful)),

            HookPoint::PostSync {
                bytes_transferred,
                duration_ms,
            } => ClevEvent::new(
                "Sync completed: {Bytes} bytes in {DurationMs}ms",
                "Information",
            )
            .with_property("Bytes", serde_json::json!(*bytes_transferred))
            .with_property("DurationMs", serde_json::json!(*duration_ms)),

            HookPoint::LinkSpeedMeasured {
                bandwidth_bps,
                latency_us,
            } => ClevEvent::new(
                "Link speed: {BandwidthBps} B/s, latency: {LatencyUs}µs",
                "Information",
            )
            .with_property("BandwidthBps", serde_json::json!(*bandwidth_bps))
            .with_property("LatencyUs", serde_json::json!(*latency_us)),

            _ => return Ok(()),
        };

        self.client.send_event(event).await?;
        Ok(())
    }
}
