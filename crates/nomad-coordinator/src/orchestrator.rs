use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio::sync::{mpsc, oneshot, RwLock};
use tonic::Status;
use tracing::{error, info, warn};

use nomad_core::config::CoordinatorConfig;
use nomad_core::events::HookPoint;
use nomad_core::state::{SystemState, Trigger};
use nomad_plugin::registry::PluginRegistry;
use nomad_process::health::check_server_ready;
use nomad_process::manager::McProcessManager;
use nomad_proxy::VelocityClient;
use nomad_proxy::protocol::ProxyStatus;
use nomad_rcon::RconClient;
use nomad_sync::rsync::RsyncRunner;
use nomad_proto::nomad::v1::*;

use crate::state_persist;

/// Shared coordinator state protected by RwLock.
pub struct CoordinatorState {
    pub system_state: SystemState,
    pub agent_connected: bool,
    pub agent_hostname: Option<String>,
    pub agent_addr: Option<String>,
    pub config: CoordinatorConfig,

    /// Channel to send commands to the connected agent.
    pub agent_tx: Option<mpsc::Sender<Result<CoordinatorMessage, Status>>>,

    /// Heartbeat tracking.
    pub last_heartbeat: Option<Instant>,

    /// Oneshot channels for waiting on agent responses.
    pub pending_server_ready: Option<oneshot::Sender<ServerReady>>,
    pub pending_server_stopped: Option<oneshot::Sender<ServerStopped>>,
    pub pending_sync_complete: Option<oneshot::Sender<SyncComplete>>,

    /// Event history ring buffer.
    pub events: std::collections::VecDeque<Event>,
}

impl CoordinatorState {
    pub fn new(system_state: SystemState, config: CoordinatorConfig) -> Self {
        Self {
            system_state,
            agent_connected: false,
            agent_hostname: None,
            agent_addr: None,
            config,
            agent_tx: None,
            last_heartbeat: None,
            pending_server_ready: None,
            pending_server_stopped: None,
            pending_sync_complete: None,
            events: std::collections::VecDeque::with_capacity(200),
        }
    }

    /// Apply a state transition and persist to disk.
    pub async fn transition(
        &mut self,
        trigger: &Trigger,
        registry: &PluginRegistry,
    ) -> Result<SystemState> {
        let old = self.system_state;
        let new = self
            .system_state
            .transition(trigger)
            .ok_or_else(|| anyhow::anyhow!("Invalid transition from {old} with {trigger:?}"))?;

        info!(%old, %new, "State transition");
        self.system_state = new;

        // Persist state
        if let Err(e) = state_persist::save_state(&self.config.general.state_file, new).await {
            error!(error = %e, "Failed to persist state");
        }

        // Dispatch hook
        registry
            .dispatch(&HookPoint::StateChanged { old, new })
            .await;

        // Record event
        self.record_event("state_changed", &format!("{old} → {new}"));

        Ok(new)
    }

    /// Send a command to the connected agent.
    pub async fn send_to_agent(&self, msg: CoordinatorMessage) -> Result<()> {
        let tx = self
            .agent_tx
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("No agent connected"))?;
        tx.send(Ok(msg))
            .await
            .map_err(|_| anyhow::anyhow!("Agent channel closed"))
    }

    pub fn record_event(&mut self, event_type: &str, message: &str) {
        let event = Event {
            id: uuid::Uuid::new_v4().to_string(),
            event_type: event_type.to_string(),
            message: message.to_string(),
            timestamp: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
            metadata: Default::default(),
        };
        if self.events.len() >= 200 {
            self.events.pop_front();
        }
        self.events.push_back(event);
    }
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

// =============================================================================
// Migration orchestration
// =============================================================================

/// Migrate from Homelab to PC.
///
/// Sequence: RCON save-all → stop homelab MC → rsync homelab→PC → agent starts MC →
/// wait for ready → switch Velocity → transition to PcActive.
pub async fn migrate_to_pc(
    state: &Arc<RwLock<CoordinatorState>>,
    registry: &Arc<RwLock<PluginRegistry>>,
) {
    info!("Starting migration: Homelab → PC");

    // 1. Transition to MigratingToPc
    {
        let reg = registry.read().await;
        let mut s = state.write().await;

        reg.dispatch(&HookPoint::PreMigration {
            from: SystemState::HomelabActive,
            to: SystemState::PcActive,
        })
        .await;

        if let Err(e) = s.transition(&Trigger::AgentConnected, &reg).await {
            error!(error = %e, "Failed to transition to MigratingToPc");
            return;
        }
    }

    let config = state.read().await.config.clone();

    // 2. Tell Velocity we're migrating
    if let Err(e) = set_velocity_status(&config, ProxyStatus::Migrating).await {
        warn!(error = %e, "Failed to set Velocity migrating status");
    }

    // 3. RCON save-all + stop on homelab MC server
    let rcon_addr = SocketAddr::from(([127, 0, 0, 1], config.minecraft.rcon_port));
    let save_timeout = Duration::from_secs(config.minecraft.save_timeout_secs);
    match rcon_save_and_stop(rcon_addr, &config.minecraft.rcon_password, save_timeout).await {
        Ok(()) => info!("Homelab MC server stopped via RCON"),
        Err(e) => warn!(error = %e, "RCON save/stop failed, will try process kill"),
    }

    // 4. Wait for homelab MC process to exit (give it a moment after RCON stop)
    tokio::time::sleep(Duration::from_secs(3)).await;

    // 5. Rsync homelab → PC
    let agent_hostname = state.read().await.agent_hostname.clone().unwrap_or_default();
    let rsync_runner = build_rsync_runner(&config);
    let source = format!("{}/", config.minecraft.server_dir.display());
    let destination = format!(
        "{agent_hostname}:{}",
        config.minecraft.server_dir.display()
    );
    info!(%source, %destination, "Starting rsync homelab → PC");
    match rsync_runner.sync(&source, &destination, true).await {
        Ok(result) => {
            info!(
                bytes = result.bytes_transferred,
                duration_ms = result.duration_ms,
                "Rsync complete"
            );

            registry.read().await.dispatch(&HookPoint::PostSync {
                bytes_transferred: result.bytes_transferred,
                duration_ms: result.duration_ms,
            }).await;
        }
        Err(e) => {
            error!(error = %e, "Rsync failed, aborting migration");
            let reg = registry.read().await;
            let mut s = state.write().await;
            let _ = s.transition(&Trigger::MigrationFailed { reason: e.to_string() }, &reg).await;
            return;
        }
    }

    // 6. Tell agent to start MC server
    {
        let s = state.read().await;
        let cmd = CoordinatorMessage {
            payload: Some(coordinator_message::Payload::StartServer(StartServer {
                config_overrides: Default::default(),
            })),
        };
        if let Err(e) = s.send_to_agent(cmd).await {
            error!(error = %e, "Failed to send StartServer to agent");
            let reg = registry.read().await;
            let mut s = state.write().await;
            let _ = s.transition(&Trigger::MigrationFailed { reason: e.to_string() }, &reg).await;
            return;
        }
    }

    // 7. Wait for ServerReady from agent
    let server_ready = wait_for_server_ready(state).await;
    match server_ready {
        Ok(ready) => {
            info!(port = ready.port, pid = ready.pid, "PC MC server is ready");

            registry.read().await.dispatch(&HookPoint::ServerStarted {
                node: "pc".into(),
                pid: ready.pid as u32,
            }).await;
        }
        Err(e) => {
            error!(error = %e, "Timed out waiting for PC server ready");
            let reg = registry.read().await;
            let mut s = state.write().await;
            let _ = s.transition(&Trigger::MigrationFailed { reason: e.to_string() }, &reg).await;
            return;
        }
    }

    // 8. Switch Velocity to PC backend
    if let Err(e) = set_velocity_active(&config, "pc").await {
        warn!(error = %e, "Failed to switch Velocity to PC");
    }
    if let Err(e) = set_velocity_status(&config, ProxyStatus::Online).await {
        warn!(error = %e, "Failed to set Velocity online");
    }

    // 9. Transition to PcActive
    {
        let reg = registry.read().await;
        let mut s = state.write().await;
        if let Err(e) = s.transition(&Trigger::MigrationSucceeded, &reg).await {
            error!(error = %e, "Failed to transition to PcActive");
            return;
        }

        reg.dispatch(&HookPoint::PostMigration {
            from: SystemState::HomelabActive,
            to: SystemState::PcActive,
        })
        .await;
    }

    info!("Migration complete: now PC_ACTIVE");
}

/// Migrate from PC back to Homelab.
///
/// Triggered when agent disconnects (graceful or timeout).
pub async fn migrate_to_homelab(
    state: &Arc<RwLock<CoordinatorState>>,
    registry: &Arc<RwLock<PluginRegistry>>,
    graceful: bool,
) {
    info!(graceful, "Starting migration: PC → Homelab");

    // 1. Transition to MigratingToHomelab
    {
        let reg = registry.read().await;
        let mut s = state.write().await;

        reg.dispatch(&HookPoint::PreMigration {
            from: SystemState::PcActive,
            to: SystemState::HomelabActive,
        })
        .await;

        if let Err(e) = s.transition(&Trigger::AgentDisconnected { graceful }, &reg).await {
            error!(error = %e, "Failed to transition to MigratingToHomelab");
            return;
        }
    }

    let config = state.read().await.config.clone();

    // 2. Tell Velocity we're migrating
    if let Err(e) = set_velocity_status(&config, ProxyStatus::Migrating).await {
        warn!(error = %e, "Failed to set Velocity migrating status");
    }

    // 3. If graceful and agent is still reachable, it already stopped the server.
    //    Try rsync from PC → homelab. If PC is unreachable, skip and use last data.
    let agent_hostname = state.read().await.agent_hostname.clone().unwrap_or_default();
    if !agent_hostname.is_empty() {
        let rsync_runner = build_rsync_runner(&config);
        let source = format!(
            "{agent_hostname}:{}/",
            config.minecraft.server_dir.display()
        );
        let destination = format!("{}/", config.minecraft.server_dir.display());
        info!(%source, %destination, "Attempting rsync PC → homelab");
        match rsync_runner.sync(&source, &destination, true).await {
            Ok(result) => {
                info!(
                    bytes = result.bytes_transferred,
                    duration_ms = result.duration_ms,
                    "Rsync from PC complete"
                );
                registry.read().await.dispatch(&HookPoint::PostSync {
                    bytes_transferred: result.bytes_transferred,
                    duration_ms: result.duration_ms,
                }).await;
            }
            Err(e) => {
                warn!(
                    error = %e,
                    "Rsync from PC failed (PC may be unreachable), using last known data"
                );
            }
        }
    } else {
        warn!("No agent hostname known, skipping rsync — using last known data");
    }

    // 4. Start homelab MC server
    let mut local_mc = McProcessManager::new(
        config.minecraft.server_dir.clone(),
        config.minecraft.start_command.clone(),
    );

    match local_mc.start().await {
        Ok(pid) => {
            info!(pid, "Homelab MC server started, waiting for readiness");
        }
        Err(e) => {
            error!(error = %e, "Failed to start homelab MC server");
            let reg = registry.read().await;
            let mut s = state.write().await;
            let _ = s.transition(&Trigger::MigrationFailed { reason: e.to_string() }, &reg).await;
            return;
        }
    }

    // 5. Wait for homelab MC server to be ready
    let mc_addr = SocketAddr::from(([127, 0, 0, 1], 25566)); // homelab runs on 25566 (Velocity on 25565)
    let mut ready = false;
    for _ in 0..120 {
        if check_server_ready(mc_addr, Duration::from_secs(2)).await {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    if !ready {
        warn!("Homelab MC server readiness check timed out, proceeding anyway");
    }

    registry.read().await.dispatch(&HookPoint::ServerStarted {
        node: "homelab".into(),
        pid: local_mc.pid().unwrap_or(0),
    }).await;

    // 6. Switch Velocity to homelab backend
    if let Err(e) = set_velocity_active(&config, "homelab").await {
        warn!(error = %e, "Failed to switch Velocity to homelab");
    }
    if let Err(e) = set_velocity_status(&config, ProxyStatus::Online).await {
        warn!(error = %e, "Failed to set Velocity online");
    }

    // 7. Transition to HomelabActive
    {
        let reg = registry.read().await;
        let mut s = state.write().await;
        if let Err(e) = s.transition(&Trigger::MigrationSucceeded, &reg).await {
            error!(error = %e, "Failed to transition to HomelabActive");
            return;
        }

        reg.dispatch(&HookPoint::PostMigration {
            from: SystemState::PcActive,
            to: SystemState::HomelabActive,
        })
        .await;
    }

    info!("Migration complete: now HOMELAB_ACTIVE");
}

// =============================================================================
// Helpers
// =============================================================================

async fn rcon_save_and_stop(
    addr: SocketAddr,
    password: &str,
    save_timeout: Duration,
) -> Result<()> {
    let mut rcon = RconClient::connect(addr, password)
        .await
        .context("RCON connect failed")?;

    info!("Notifying players of migration");
    rcon.command("say Server migrating, please wait...")
        .await
        .ok();

    info!("Sending save-all flush (timeout: {:?})", save_timeout);
    match rcon.save_all_and_wait(save_timeout).await {
        Ok(response) => info!(%response, "Save completed"),
        Err(e) => warn!(error = %e, "Save may not have completed fully, proceeding anyway"),
    }

    info!("Sending stop via RCON");
    rcon.command("stop").await.context("stop failed")?;
    Ok(())
}

pub fn build_rsync_runner(config: &CoordinatorConfig) -> RsyncRunner {
    let mut runner = RsyncRunner::new(&config.sync.rsync_binary);
    runner.ssh_key = config.sync.ssh_key.clone();
    runner.max_retries = config.sync.max_retries;
    runner.exclude = config.sync.exclude.clone();
    runner
}

async fn set_velocity_status(config: &CoordinatorConfig, status: ProxyStatus) -> Result<()> {
    let addr: SocketAddr = config.proxy.velocity_command_addr.parse()?;
    let client = VelocityClient::new(addr);
    client.set_status(status).await?;
    Ok(())
}

async fn set_velocity_active(config: &CoordinatorConfig, backend: &str) -> Result<()> {
    let addr: SocketAddr = config.proxy.velocity_command_addr.parse()?;
    let client = VelocityClient::new(addr);
    client.set_active(backend).await?;
    Ok(())
}

async fn wait_for_server_ready(
    state: &Arc<RwLock<CoordinatorState>>,
) -> Result<ServerReady> {
    let (tx, rx) = oneshot::channel();
    {
        let mut s = state.write().await;
        s.pending_server_ready = Some(tx);
    }

    tokio::time::timeout(Duration::from_secs(300), rx)
        .await
        .map_err(|_| anyhow::anyhow!("Timed out waiting for ServerReady (5 min)"))?
        .map_err(|_| anyhow::anyhow!("ServerReady channel dropped"))
}
