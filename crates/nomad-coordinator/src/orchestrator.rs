use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use tokio::sync::{mpsc, oneshot, Mutex, RwLock};
use tonic::Status;
use tracing::{error, info, warn};

use nomad_core::config::CoordinatorConfig;
use nomad_core::events::HookPoint;
use nomad_core::state::{SystemState, Trigger};
use nomad_plugin::registry::PluginRegistry;
use nomad_process::health::check_server_ready;
use nomad_process::manager::McProcessManager;
use nomad_proxy::protocol::ProxyStatus;
use nomad_proxy::VelocityClient;
use nomad_rcon::RconClient;
use nomad_sync::rsync::RsyncRunner;
use nomad_proto::nomad::v1::*;

use crate::state_persist;

// =============================================================================
// State
// =============================================================================

pub struct CoordinatorState {
    pub system_state: SystemState,
    pub agent_connected: bool,
    pub agent_hostname: Option<String>,
    pub config: CoordinatorConfig,

    /// Persistent handle to the homelab MC server process.
    pub homelab_mc: Arc<Mutex<McProcessManager>>,

    /// Channel to send commands to the connected agent.
    pub agent_tx: Option<mpsc::Sender<Result<CoordinatorMessage, Status>>>,

    /// Heartbeat tracking.
    pub last_heartbeat: Option<std::time::Instant>,

    /// Oneshot channels for waiting on agent responses.
    pub pending_server_ready: Option<oneshot::Sender<ServerReady>>,
    pub pending_server_stopped: Option<oneshot::Sender<ServerStopped>>,
    pub pending_sync_complete: Option<oneshot::Sender<SyncComplete>>,
    pub pending_permission_validation: Option<oneshot::Sender<PermissionValidationResult>>,

    /// Sync tracking (persisted).
    pub last_successful_sync: Option<DateTime<Utc>>,
    pub sync_failure_reason: Option<String>,

    /// Set when agent sends ShuttingDown — suppresses heartbeat failover
    /// and tells the disconnect handler the shutdown was coordinated.
    pub agent_shutting_down: bool,

    /// Set after the coordinator successfully syncs during a graceful shutdown,
    /// so the disconnect handler can skip a redundant rsync.
    pub shutdown_sync_completed: bool,

    /// Which node held the latest world data when we last entered Unstable.
    /// "pc" means the PC's data is current (e.g. PC→homelab sync failed),
    /// "homelab" means homelab's data is current (e.g. homelab→PC sync failed).
    /// Used to avoid overwriting current data on reconnect.
    pub unstable_data_node: Option<String>,

    /// Event history ring buffer.
    pub events: std::collections::VecDeque<Event>,

    /// Agent metadata (from Hello message).
    pub agent_version: Option<String>,
    pub agent_os: Option<String>,

    /// Last link speed measurement result.
    pub last_link_speed: Option<LinkSpeedResult>,

    /// When the current system state was entered.
    pub state_changed_at: Option<DateTime<Utc>>,

    /// Last server info from agent heartbeat.
    pub last_server_info: Option<ServerInfo>,
}

impl CoordinatorState {
    pub fn new(
        system_state: SystemState,
        config: CoordinatorConfig,
        homelab_mc: Arc<Mutex<McProcessManager>>,
    ) -> Self {
        Self {
            system_state,
            agent_connected: false,
            agent_hostname: None,
            config,
            homelab_mc,
            agent_tx: None,
            last_heartbeat: None,
            pending_server_ready: None,
            pending_server_stopped: None,
            pending_sync_complete: None,
            pending_permission_validation: None,
            last_successful_sync: None,
            sync_failure_reason: None,
            agent_shutting_down: false,
            shutdown_sync_completed: false,
            unstable_data_node: None,
            events: std::collections::VecDeque::with_capacity(200),
            agent_version: None,
            agent_os: None,
            last_link_speed: None,
            state_changed_at: Some(Utc::now()),
            last_server_info: None,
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
        self.state_changed_at = Some(Utc::now());

        if let Err(e) = state_persist::save_state(
            &self.config.general.state_file,
            new,
            self.last_successful_sync,
        )
        .await
        {
            error!(error = %e, "Failed to persist state");
        }

        registry.dispatch(&HookPoint::StateChanged { old, new }).await;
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
// ensure_homelab_running — the universal recovery function
// =============================================================================

/// Guarantees the homelab MC server is running and Velocity points to it.
/// Does NOT transition state — the caller decides HomelabActive vs Unstable.
pub async fn ensure_homelab_running(
    state: &Arc<RwLock<CoordinatorState>>,
    registry: &Arc<RwLock<PluginRegistry>>,
) {
    let (homelab_mc, config) = {
        let s = state.read().await;
        let from = s.system_state;
        registry
            .read()
            .await
            .dispatch(&HookPoint::RecoveryStarted { from })
            .await;
        (s.homelab_mc.clone(), s.config.clone())
    };

    // Start MC server if not running
    {
        let mut mc = homelab_mc.lock().await;
        if !mc.is_running() {
            info!("Starting homelab MC server...");
            match mc.start().await {
                Ok(pid) => {
                    info!(pid, "Homelab MC server process started");
                    registry
                        .read()
                        .await
                        .dispatch(&HookPoint::ServerStarted {
                            node: "homelab".into(),
                            pid,
                        })
                        .await;
                }
                Err(e) => {
                    error!(error = %e, "Failed to start homelab MC server");
                    return;
                }
            }
        } else {
            info!("Homelab MC server already running");
        }
    }

    // Wait for SLP readiness
    let mc_addr = SocketAddr::from(([127, 0, 0, 1], config.minecraft.server_port));
    let mut ready = false;
    for _ in 0..120 {
        if check_server_ready(mc_addr, Duration::from_secs(2)).await {
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    if !ready {
        warn!("Homelab MC readiness timed out, proceeding — server may still be loading");
    }

    // Switch Velocity to homelab
    if let Err(e) = set_velocity_active(&config, "homelab").await {
        warn!(error = %e, "Failed to switch Velocity to homelab");
    }
    if let Err(e) = set_velocity_status(&config, ProxyStatus::Online).await {
        warn!(error = %e, "Failed to set Velocity online");
    }
}

// =============================================================================
// Warning countdown
// =============================================================================

/// Send a command to whichever MC server is currently active.
/// Homelab-side: stdin to the local MC process.
/// PC-side: ConsoleCommand forwarded to the agent.
async fn send_active_mc_command(state: &Arc<RwLock<CoordinatorState>>, command: &str) {
    let s = state.read().await;
    match s.system_state {
        SystemState::HomelabActive
        | SystemState::MigratingToPc
        | SystemState::Unstable => {
            let homelab_mc = s.homelab_mc.clone();
            drop(s);
            let mut mc = homelab_mc.lock().await;
            if mc.is_running() && let Err(e) = mc.send_command(command).await {
                warn!(error = %e, "Failed to send command to homelab MC");
            }
        }
        SystemState::PcActive | SystemState::MigratingToHomelab => {
            let msg = CoordinatorMessage {
                payload: Some(coordinator_message::Payload::ConsoleCommand(ConsoleCommand {
                    command: command.to_string(),
                })),
            };
            if let Err(e) = s.send_to_agent(msg).await {
                warn!(error = %e, "Failed to forward command to agent MC");
            }
        }
    }
}

fn format_duration_human(secs: u64) -> String {
    if secs >= 60 && secs.is_multiple_of(60) {
        let mins = secs / 60;
        if mins == 1 { "1 minute".to_string() } else { format!("{mins} minutes") }
    } else {
        format!("{secs} seconds")
    }
}

/// Run a countdown that sends in-game warnings at standard milestones.
/// Returns `true` if the countdown completed, `false` if aborted (agent
/// disconnected or state changed).
async fn run_migration_countdown(
    state: &Arc<RwLock<CoordinatorState>>,
    total_secs: u64,
    action: &str,
    expected_states: &[SystemState],
) -> bool {
    if total_secs == 0 {
        return true;
    }

    // Milestone times (seconds remaining) at which to warn players.
    const MILESTONES: &[u64] = &[300, 240, 180, 120, 60, 30, 10, 5];

    let start = tokio::time::Instant::now();
    let deadline = start + Duration::from_secs(total_secs);

    // Initial announcement
    let msg = format!("say [Server] {action} in {}", format_duration_human(total_secs));
    send_active_mc_command(state, &msg).await;

    for &remaining in MILESTONES {
        if remaining >= total_secs {
            continue;
        }
        let announce_at = deadline - Duration::from_secs(remaining);
        tokio::time::sleep_until(announce_at).await;

        // Check that we should still continue
        {
            let s = state.read().await;
            if !s.agent_connected || !expected_states.contains(&s.system_state) {
                info!("Migration countdown aborted — state changed");
                return false;
            }
        }

        let msg = format!("say [Server] {action} in {}", format_duration_human(remaining));
        send_active_mc_command(state, &msg).await;
    }

    // Wait for the deadline
    tokio::time::sleep_until(deadline).await;

    // Final validity check
    let s = state.read().await;
    if !s.agent_connected || !expected_states.contains(&s.system_state) {
        info!("Migration countdown aborted — state changed at deadline");
        return false;
    }
    true
}

// =============================================================================
// Migrate: Homelab → PC
// =============================================================================

pub async fn migrate_to_pc(
    state: &Arc<RwLock<CoordinatorState>>,
    registry: &Arc<RwLock<PluginRegistry>>,
) {
    // Warning countdown before migration starts
    let warning_secs = state.read().await.config.agent.migration_warning_secs;
    if warning_secs > 0 {
        info!(warning_secs, "Starting migration countdown");
        let valid = run_migration_countdown(
            state,
            warning_secs,
            "Server migrating",
            &[SystemState::HomelabActive, SystemState::Unstable],
        ).await;
        if !valid {
            warn!("Migration aborted — agent disconnected or state changed during countdown");
            return;
        }
    }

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

    let (config, agent_os) = {
        let s = state.read().await;
        (s.config.clone(), s.agent_os.clone())
    };

    // 2. Tell Velocity we're migrating
    let _ = set_velocity_status(&config, ProxyStatus::Migrating).await;

    // 3. RCON save-all + stop homelab MC
    let homelab_mc = state.read().await.homelab_mc.clone();
    let rcon_addr = SocketAddr::from(([127, 0, 0, 1], config.minecraft.rcon_port));
    let save_timeout = Duration::from_secs(config.minecraft.save_timeout_secs);
    if let Err(e) = rcon_save_and_stop(rcon_addr, &config.minecraft.rcon_password, save_timeout).await {
        warn!(error = %e, "RCON save/stop failed, falling back to stdin commands");
        let mut mc = homelab_mc.lock().await;
        // stdin fallback: send save-all + stop directly to the server process
        if mc.is_running() {
            info!("Sending save-all via stdin");
            let _ = mc.send_command("save-all").await;
            // Give the server time to flush chunks to disk
            tokio::time::sleep(Duration::from_secs(5)).await;
            info!("Sending stop via stdin");
            let _ = mc.send_command("stop").await;
        }
    }

    // 4. Wait for homelab MC to exit
    {
        let mut mc = homelab_mc.lock().await;
        if mc.is_running() {
            let _ = mc.stop(Duration::from_secs(15)).await;
        }
    }

    // Brief delay for Windows to release file handles (session.lock, etc.)
    #[cfg(windows)]
    tokio::time::sleep(Duration::from_secs(1)).await;

    // 5. Rsync homelab → PC
    //    Skip if recovering from Unstable where PC already has the latest data
    //    (e.g. PC→homelab sync failed on previous disconnect).
    let skip_sync = {
        let s = state.read().await;
        s.unstable_data_node.as_deref() == Some("pc")
    };

    if skip_sync {
        info!("Skipping rsync homelab → PC — PC already has the latest data (recovering from Unstable)");
        let mut s = state.write().await;
        s.unstable_data_node = None;
    } else {
        let rsync_runner = build_rsync_runner(&config, agent_os.as_deref());
        let source = local_rsync_path(&config);
        let destination = remote_rsync_path(&config);
        info!(%source, %destination, "Starting rsync homelab → PC");
        match rsync_runner.sync(&source, &destination, true).await {
            Ok(result) => {
                info!(bytes = result.bytes_transferred, duration_ms = result.duration_ms, "Rsync complete");
                let mut s = state.write().await;
                s.last_successful_sync = Some(Utc::now());
                s.sync_failure_reason = None;
                s.unstable_data_node = None;
                drop(s);
                registry.read().await.dispatch(&HookPoint::PostSync {
                    bytes_transferred: result.bytes_transferred,
                    duration_ms: result.duration_ms,
                }).await;
            }
            Err(e) => {
                error!(error = %e, "Rsync failed — entering Unstable (no server will run)");
                let reg = registry.read().await;
                let mut s = state.write().await;
                s.sync_failure_reason = Some(e.to_string());
                // Homelab was the active server → it has the latest data
                s.unstable_data_node = Some("homelab".to_string());
                let _ = s.transition(&Trigger::SyncFailed { reason: e.to_string() }, &reg).await;
                reg.dispatch(&HookPoint::Unstable { reason: e.to_string() }).await;
                drop(s);
                drop(reg);
                enter_unstable(&state.read().await.config.clone(), &state.read().await.homelab_mc.clone()).await;
                return;
            }
        }
    }

    // 5b. Validate file permissions on the remote PC
    {
        let remote_dir = config.sync.remote_server_dir.display().to_string();
        match validate_remote_permissions(state, &remote_dir).await {
            Ok(result) if result.success => {
                info!(files_checked = result.files_checked, "Remote permission validation passed");
            }
            Ok(result) => {
                let reason = format!(
                    "Permission validation failed on PC: {}/{} files inaccessible, first: {}",
                    result.failures_count,
                    result.files_checked,
                    result.failed_paths.first().map(|s| s.as_str()).unwrap_or("unknown"),
                );
                error!(%reason, "Post-sync validation failed — entering Unstable");
                let reg = registry.read().await;
                let mut s = state.write().await;
                s.sync_failure_reason = Some(reason.clone());
                s.unstable_data_node = Some("homelab".to_string());
                let _ = s.transition(&Trigger::SyncFailed { reason: reason.clone() }, &reg).await;
                reg.dispatch(&HookPoint::Unstable { reason }).await;
                drop(s);
                drop(reg);
                enter_unstable(&state.read().await.config.clone(), &state.read().await.homelab_mc.clone()).await;
                return;
            }
            Err(e) => {
                let reason = format!("Permission validation communication error: {e}");
                error!(%reason, "Post-sync validation failed — entering Unstable");
                let reg = registry.read().await;
                let mut s = state.write().await;
                s.sync_failure_reason = Some(reason.clone());
                s.unstable_data_node = Some("homelab".to_string());
                let _ = s.transition(&Trigger::SyncFailed { reason: reason.clone() }, &reg).await;
                reg.dispatch(&HookPoint::Unstable { reason }).await;
                drop(s);
                drop(reg);
                enter_unstable(&state.read().await.config.clone(), &state.read().await.homelab_mc.clone()).await;
                return;
            }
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
            error!(error = %e, "Failed to send StartServer to agent — recovering");
            drop(s);
            let reg = registry.read().await;
            let mut s = state.write().await;
            let _ = s.transition(&Trigger::MigrationFailed { reason: e.to_string() }, &reg).await;
            drop(s);
            drop(reg);
            ensure_homelab_running(state, registry).await;
            return;
        }
    }

    // 7. Wait for ServerReady
    match wait_for_server_ready(state).await {
        Ok(ready) => {
            info!(port = ready.port, pid = ready.pid, "PC MC server is ready");
            registry.read().await.dispatch(&HookPoint::ServerStarted {
                node: "pc".into(),
                pid: ready.pid as u32,
            }).await;
        }
        Err(e) => {
            error!(error = %e, "Timed out waiting for PC server — recovering");
            let reg = registry.read().await;
            let mut s = state.write().await;
            let _ = s.transition(&Trigger::MigrationFailed { reason: e.to_string() }, &reg).await;
            drop(s);
            drop(reg);
            ensure_homelab_running(state, registry).await;
            return;
        }
    }

    // 8. Switch Velocity to PC
    let _ = set_velocity_active(&config, "pc").await;
    let _ = set_velocity_status(&config, ProxyStatus::Online).await;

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
        }).await;
    }

    info!("Migration complete: now PC_ACTIVE");
}

// =============================================================================
// Migrate: PC → Homelab
// =============================================================================

pub async fn migrate_to_homelab(
    state: &Arc<RwLock<CoordinatorState>>,
    registry: &Arc<RwLock<PluginRegistry>>,
    graceful: bool,
    sync_already_done: bool,
) {
    info!(graceful, sync_already_done, "Starting migration: PC → Homelab");

    // 1. Transition to MigratingToHomelab
    {
        let reg = registry.read().await;
        let mut s = state.write().await;
        reg.dispatch(&HookPoint::PreMigration {
            from: SystemState::PcActive,
            to: SystemState::HomelabActive,
        }).await;
        if let Err(e) = s.transition(&Trigger::AgentDisconnected { graceful }, &reg).await {
            error!(error = %e, "Failed to transition to MigratingToHomelab");
            return;
        }
    }

    let (config, agent_os) = {
        let s = state.read().await;
        (s.config.clone(), s.agent_os.clone())
    };
    let _ = set_velocity_status(&config, ProxyStatus::Migrating).await;

    // 2. Rsync PC → homelab (skip if already done during graceful shutdown)
    let mut sync_failed = false;
    let mut sync_error: Option<String> = None;

    if sync_already_done {
        info!("Skipping rsync — already completed during graceful shutdown");
    } else {
        let rsync_runner = build_rsync_runner(&config, agent_os.as_deref());
        let source = remote_rsync_path(&config);
        let destination = local_rsync_path(&config);
        info!(%source, %destination, "Attempting rsync PC → homelab");
        match rsync_runner.sync(&source, &destination, true).await {
            Ok(result) => {
                info!(bytes = result.bytes_transferred, duration_ms = result.duration_ms, "Rsync complete");
                let mut s = state.write().await;
                s.last_successful_sync = Some(Utc::now());
                s.sync_failure_reason = None;
                drop(s);
                registry.read().await.dispatch(&HookPoint::PostSync {
                    bytes_transferred: result.bytes_transferred,
                    duration_ms: result.duration_ms,
                }).await;

                // Validate local permissions after sync
                if let Err(e) = validate_local_permissions(&config.minecraft.server_dir).await {
                    warn!(error = %e, "Local permission validation failed after PC → homelab sync");
                    sync_failed = true;
                    sync_error = Some(e.to_string());
                    state.write().await.sync_failure_reason = Some(e.to_string());
                }
            }
            Err(e) => {
                warn!(error = %e, "Rsync from PC failed");
                sync_failed = true;
                sync_error = Some(e.to_string());
                state.write().await.sync_failure_reason = Some(e.to_string());
            }
        }
    }

    // 3. Transition and recover based on sync result
    if sync_failed {
        let reason = sync_error.unwrap_or_else(|| "rsync failed".into());
        {
            let reg = registry.read().await;
            let mut s = state.write().await;
            // PC was the active server → it has the latest data
            s.unstable_data_node = Some("pc".to_string());
            let _ = s.transition(&Trigger::SyncFailed { reason: reason.clone() }, &reg).await;
            reg.dispatch(&HookPoint::Unstable { reason: reason.clone() }).await;
        }
        let config = state.read().await.config.clone();
        let homelab_mc = state.read().await.homelab_mc.clone();
        enter_unstable(&config, &homelab_mc).await;
        info!("Migration complete: now UNSTABLE (sync failed, no server running)");
    } else {
        ensure_homelab_running(state, registry).await;
        let reg = registry.read().await;
        let mut s = state.write().await;
        let _ = s.transition(&Trigger::MigrationSucceeded, &reg).await;
        reg.dispatch(&HookPoint::PostMigration {
            from: SystemState::PcActive,
            to: SystemState::HomelabActive,
        }).await;
        info!("Migration complete: now HOMELAB_ACTIVE");
    }
}

// =============================================================================
// Abort migration (agent disconnect during MigratingToPc)
// =============================================================================

pub async fn abort_migration_to_pc(
    state: &Arc<RwLock<CoordinatorState>>,
    registry: &Arc<RwLock<PluginRegistry>>,
) {
    warn!("Agent disconnected during migration to PC — aborting, recovering homelab");

    ensure_homelab_running(state, registry).await;

    let reg = registry.read().await;
    let mut s = state.write().await;
    let _ = s.transition(&Trigger::AgentDisconnected { graceful: false }, &reg).await;
    info!("Abort complete: now HOMELAB_ACTIVE");
}

// =============================================================================
// Graceful agent shutdown (CLI-triggered)
// =============================================================================

/// Warn players, stop PC MC, sync data, and recover homelab.
/// Called via the GracefulShutdown control RPC.
pub async fn graceful_agent_shutdown(
    state: &Arc<RwLock<CoordinatorState>>,
    registry: &Arc<RwLock<PluginRegistry>>,
) {
    let warning_secs = state.read().await.config.agent.migration_warning_secs;

    // 1. Warning countdown (messages sent to PC MC via agent)
    if warning_secs > 0 {
        info!(warning_secs, "Starting graceful shutdown countdown");
        let valid = run_migration_countdown(
            state,
            warning_secs,
            "Server shutting down",
            &[SystemState::PcActive],
        ).await;
        if !valid {
            warn!("Graceful shutdown aborted — agent disconnected or state changed during countdown");
            return;
        }
    }

    // 2. Re-check state
    {
        let s = state.read().await;
        if s.system_state != SystemState::PcActive || !s.agent_connected {
            warn!("Graceful shutdown aborted — no longer PcActive or agent disconnected");
            return;
        }
    }

    info!("Countdown complete — stopping PC server");
    send_active_mc_command(state, "say [Server] Shutting down now...").await;

    let (config, agent_os) = {
        let s = state.read().await;
        (s.config.clone(), s.agent_os.clone())
    };

    // 3. Set up ServerStopped listener BEFORE sending StopServer to avoid race
    let (tx, rx) = tokio::sync::oneshot::channel::<ServerStopped>();
    state.write().await.pending_server_stopped = Some(tx);

    // 4. Tell agent to stop MC (save + stop)
    {
        let s = state.read().await;
        let stop_timeout_ms = (config.minecraft.save_timeout_secs + 15) * 1000;
        let cmd = CoordinatorMessage {
            payload: Some(coordinator_message::Payload::StopServer(StopServer {
                timeout_ms: stop_timeout_ms,
                save_first: true,
            })),
        };
        if let Err(e) = s.send_to_agent(cmd).await {
            error!(error = %e, "Failed to send StopServer to agent");
            return;
        }
    }

    // 5. Wait for ServerStopped
    match tokio::time::timeout(Duration::from_secs(120), rx).await {
        Ok(Ok(stopped)) => {
            info!(exit_code = stopped.exit_code, graceful = stopped.was_graceful, "Agent MC server stopped");
        }
        Ok(Err(_)) => warn!("ServerStopped channel dropped"),
        Err(_) => warn!("Timed out waiting for agent MC to stop"),
    }

    // 6. Rsync PC → homelab
    let rsync_runner = build_rsync_runner(&config, agent_os.as_deref());
    let source = remote_rsync_path(&config);
    let dest = local_rsync_path(&config);
    info!(%source, %dest, "Graceful shutdown sync: PC → homelab");

    let sync_ok = match rsync_runner.sync(&source, &dest, true).await {
        Ok(result) => {
            info!(bytes = result.bytes_transferred, duration_ms = result.duration_ms, "Shutdown sync complete");
            let mut s = state.write().await;
            s.last_successful_sync = Some(Utc::now());
            s.sync_failure_reason = None;
            s.shutdown_sync_completed = true;
            drop(s);
            registry.read().await.dispatch(&HookPoint::PostSync {
                bytes_transferred: result.bytes_transferred,
                duration_ms: result.duration_ms,
            }).await;

            // Validate local permissions after sync
            match validate_local_permissions(&config.minecraft.server_dir).await {
                Ok(()) => true,
                Err(e) => {
                    error!(error = %e, "Permission validation failed after graceful shutdown sync");
                    state.write().await.sync_failure_reason = Some(e.to_string());
                    false
                }
            }
        }
        Err(e) => {
            error!(error = %e, "Graceful shutdown sync failed");
            state.write().await.sync_failure_reason = Some(e.to_string());
            false
        }
    };

    if sync_ok {
        // 7. Recover homelab
        ensure_homelab_running(state, registry).await;

        // 8. Transition to HomelabActive
        let reg = registry.read().await;
        let mut s = state.write().await;
        if let Err(e) = s.transition(&Trigger::Reset, &reg).await {
            error!(error = %e, "Failed to transition to HomelabActive after graceful shutdown");
        }
        reg.dispatch(&HookPoint::PostMigration {
            from: SystemState::PcActive,
            to: SystemState::HomelabActive,
        }).await;
        info!("Graceful shutdown complete: now HOMELAB_ACTIVE");
    } else {
        // Sync failed — enter Unstable
        let reg = registry.read().await;
        let mut s = state.write().await;
        s.unstable_data_node = Some("pc".to_string());
        let _ = s.transition(&Trigger::SyncFailed { reason: "graceful shutdown sync failed".into() }, &reg).await;
        reg.dispatch(&HookPoint::Unstable { reason: "graceful shutdown sync failed".into() }).await;
        drop(s);
        drop(reg);
        let config = state.read().await.config.clone();
        let homelab_mc = state.read().await.homelab_mc.clone();
        enter_unstable(&config, &homelab_mc).await;
        warn!("Graceful shutdown sync failed — now UNSTABLE");
    }
}

// =============================================================================
// Helpers
// =============================================================================

/// Stop any running homelab MC process and set Velocity to UNSTABLE so players
/// are rejected with an operator error. Called when entering Unstable state.
pub async fn enter_unstable_pub(config: &CoordinatorConfig, homelab_mc: &Arc<Mutex<McProcessManager>>) {
    enter_unstable(config, homelab_mc).await;
}

async fn enter_unstable(config: &CoordinatorConfig, homelab_mc: &Arc<Mutex<McProcessManager>>) {
    // Stop MC if it happens to be running
    {
        let mut mc = homelab_mc.lock().await;
        if mc.is_running() {
            info!("Stopping homelab MC (entering Unstable)");
            let _ = mc.stop(Duration::from_secs(15)).await;
        }
    }
    // Tell Velocity to reject connections
    if let Err(e) = set_velocity_status(config, ProxyStatus::Unstable).await {
        warn!(error = %e, "Failed to set Velocity to unstable");
    }
}

async fn rcon_save_and_stop(addr: SocketAddr, password: &str, save_timeout: Duration) -> Result<()> {
    let mut rcon = RconClient::connect(addr, password)
        .await
        .context("RCON connect failed")?;
    info!("Notifying players of migration");
    rcon.command("say Server migrating, please wait...").await.ok();
    info!("Sending save-all flush (timeout: {:?})", save_timeout);
    match rcon.save_all_and_wait(save_timeout).await {
        Ok(response) => info!(%response, "Save completed"),
        Err(e) => warn!(error = %e, "Save may not have completed fully"),
    }
    info!("Sending stop via RCON");
    rcon.command("stop").await.context("stop failed")?;
    Ok(())
}

pub fn build_rsync_runner(config: &CoordinatorConfig, agent_os: Option<&str>) -> RsyncRunner {
    let mut runner = RsyncRunner::new(&config.sync.rsync_binary);
    runner.ssh_key = config.sync.ssh_key.clone();
    runner.max_retries = config.sync.max_retries;
    runner.filter = config.sync.resolve_filter();
    runner.windows_compat = agent_os == Some("windows");
    runner
}

/// Local (homelab/coordinator) rsync path, with trailing slash and normalized separators.
pub fn local_rsync_path(config: &CoordinatorConfig) -> String {
    normalize_rsync_path(&format!("{}/", config.minecraft.server_dir.display()))
}

/// Remote (agent/PC) rsync path. If `remote_host` is empty, returns a bare local path
/// (no SSH — for same-machine testing). Otherwise returns `host:path`.
pub fn remote_rsync_path(config: &CoordinatorConfig) -> String {
    let dir = normalize_rsync_path(&format!("{}/", config.sync.remote_server_dir.display()));
    if config.sync.remote_host.is_empty() {
        dir
    } else {
        format!("{}:{dir}", config.sync.remote_host)
    }
}

/// Replace Windows backslashes with forward slashes so Cygwin rsync doesn't
/// interpret them as remote paths.
fn normalize_rsync_path(path: &str) -> String {
    path.replace('\\', "/")
}

/// Send a ValidatePermissions command to the agent and wait for the result.
async fn validate_remote_permissions(
    state: &Arc<RwLock<CoordinatorState>>,
    directory: &str,
) -> Result<PermissionValidationResult> {
    let (tx, rx) = oneshot::channel();
    {
        let mut s = state.write().await;
        s.pending_permission_validation = Some(tx);
        let cmd = CoordinatorMessage {
            payload: Some(coordinator_message::Payload::ValidatePermissions(
                ValidatePermissions {
                    directory: directory.to_string(),
                },
            )),
        };
        s.send_to_agent(cmd).await?;
    }
    tokio::time::timeout(Duration::from_secs(120), rx)
        .await
        .map_err(|_| anyhow::anyhow!("Timed out waiting for permission validation"))?
        .map_err(|_| anyhow::anyhow!("Permission validation channel dropped"))
}

/// Validate file permissions locally on the coordinator (homelab).
async fn validate_local_permissions(directory: &std::path::Path) -> Result<()> {
    let result = nomad_sync::validate::validate_permissions(directory)
        .await
        .map_err(|e| anyhow::anyhow!("Permission validation error: {e}"))?;
    if result.failures.is_empty() {
        info!(files_checked = result.files_checked, "Local permission validation passed");
        Ok(())
    } else {
        Err(anyhow::anyhow!(
            "Permission validation failed: {}/{} files have bad permissions, first: {}",
            result.failures.len(),
            result.files_checked,
            result.failures[0]
        ))
    }
}

async fn set_velocity_status(config: &CoordinatorConfig, status: ProxyStatus) -> Result<()> {
    let addr: SocketAddr = config.proxy.velocity_command_addr.parse()?;
    VelocityClient::new(addr).set_status(status).await?;
    Ok(())
}

async fn set_velocity_active(config: &CoordinatorConfig, backend: &str) -> Result<()> {
    let addr: SocketAddr = config.proxy.velocity_command_addr.parse()?;
    VelocityClient::new(addr).set_active(backend).await?;
    Ok(())
}

/// Re-push the correct proxy state based on the current system state.
pub async fn refresh_proxy(config: &CoordinatorConfig, system_state: SystemState) -> Result<String> {
    let (backend, status) = match system_state {
        SystemState::HomelabActive => ("homelab", ProxyStatus::Online),
        SystemState::PcActive => ("pc", ProxyStatus::Online),
        SystemState::MigratingToPc => ("homelab", ProxyStatus::Migrating),
        SystemState::MigratingToHomelab => ("pc", ProxyStatus::Migrating),
        SystemState::Unstable => ("homelab", ProxyStatus::Unstable),
    };

    set_velocity_active(config, backend).await
        .context("failed to set proxy active backend")?;
    set_velocity_status(config, status).await
        .context("failed to set proxy status")?;

    Ok(format!("Proxy refreshed: backend={backend}, status={status:?}"))
}

async fn wait_for_server_ready(state: &Arc<RwLock<CoordinatorState>>) -> Result<ServerReady> {
    let (ready_tx, ready_rx) = oneshot::channel();
    let (stopped_tx, stopped_rx) = oneshot::channel();
    {
        let mut s = state.write().await;
        s.pending_server_ready = Some(ready_tx);
        s.pending_server_stopped = Some(stopped_tx);
    }

    let result = tokio::time::timeout(Duration::from_secs(300), async {
        tokio::select! {
            ready = ready_rx => {
                ready.map_err(|_| anyhow::anyhow!("ServerReady channel dropped"))
            }
            stopped = stopped_rx => {
                match stopped {
                    Ok(s) => Err(anyhow::anyhow!(
                        "Server stopped before becoming ready (exit_code={}, graceful={})",
                        s.exit_code, s.was_graceful
                    )),
                    Err(_) => Err(anyhow::anyhow!("ServerStopped channel dropped")),
                }
            }
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("Timed out waiting for ServerReady (5 min)"))?;

    // Clean up whichever channel wasn't consumed
    {
        let mut s = state.write().await;
        s.pending_server_ready.take();
        s.pending_server_stopped.take();
    }

    result
}
