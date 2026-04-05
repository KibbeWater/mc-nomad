use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use tokio::sync::{mpsc, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use tracing::{info, warn};

use nomad_core::events::HookPoint;
use nomad_core::state::SystemState;
use nomad_plugin::registry::PluginRegistry;
use nomad_proxy::VelocityClient;
use nomad_proxy::protocol::VelocityResponse;
use nomad_proto::nomad::v1::agent_service_server::{AgentService, AgentServiceServer};
use nomad_proto::nomad::v1::control_service_server::{ControlService, ControlServiceServer};
use nomad_proto::nomad::v1::*;

use crate::orchestrator::{self, CoordinatorState};

// === Agent Service ===

pub struct AgentServiceImpl {
    state: Arc<RwLock<CoordinatorState>>,
    registry: Arc<RwLock<PluginRegistry>>,
}

#[tonic::async_trait]
impl AgentService for AgentServiceImpl {
    type ChannelStream = ReceiverStream<Result<CoordinatorMessage, Status>>;

    async fn channel(
        &self,
        request: Request<Streaming<AgentMessage>>,
    ) -> Result<Response<Self::ChannelStream>, Status> {
        let remote_addr = request.remote_addr();
        info!(?remote_addr, "Agent connected");

        let mut inbound = request.into_inner();
        let state = self.state.clone();
        let registry = self.registry.clone();

        let (tx, rx) = mpsc::channel::<Result<CoordinatorMessage, Status>>(32);
        {
            let mut s = state.write().await;
            s.agent_tx = Some(tx);
        }

        tokio::spawn(async move {
            while let Some(result) = inbound.next().await {
                match result {
                    Ok(msg) => handle_agent_message(&state, &registry, &msg).await,
                    Err(e) => {
                        warn!(error = %e, "Error receiving from agent");
                        break;
                    }
                }
            }

            // Agent disconnected
            let (current_state, was_graceful_shutdown, sync_done) = {
                let mut s = state.write().await;
                let graceful = s.agent_shutting_down;
                let sync_done = s.shutdown_sync_completed;
                s.agent_connected = false;
                s.agent_tx = None;
                s.agent_shutting_down = false;
                s.shutdown_sync_completed = false;
                s.agent_version = None;
                s.agent_os = None;
                s.last_server_info = None;
                s.last_link_speed = None;
                let hostname = s.agent_hostname.clone().unwrap_or_default();
                info!(%hostname, graceful, sync_done, "Agent disconnected");
                registry
                    .read()
                    .await
                    .dispatch(&HookPoint::AgentDisconnected {
                        hostname,
                        graceful,
                    })
                    .await;
                (s.system_state, graceful, sync_done)
            };

            match current_state {
                SystemState::PcActive => {
                    orchestrator::migrate_to_homelab(
                        &state,
                        &registry,
                        was_graceful_shutdown,
                        sync_done,
                    ).await;
                }
                SystemState::MigratingToPc => {
                    orchestrator::abort_migration_to_pc(&state, &registry).await;
                }
                _ => {}
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

async fn handle_agent_message(
    state: &Arc<RwLock<CoordinatorState>>,
    registry: &Arc<RwLock<PluginRegistry>>,
    msg: &AgentMessage,
) {
    match &msg.payload {
        Some(agent_message::Payload::Hello(hello)) => {
            info!(
                hostname = %hello.hostname,
                version = %hello.agent_version,
                os = %hello.os,
                "Agent hello received"
            );

            let should_migrate = {
                let mut s = state.write().await;
                s.agent_connected = true;
                s.agent_hostname = Some(hello.hostname.clone());
                s.agent_version = Some(hello.agent_version.clone());
                s.agent_os = Some(hello.os.clone());
                s.last_heartbeat = Some(Instant::now());
                registry.read().await.dispatch(&HookPoint::AgentConnected {
                    hostname: hello.hostname.clone(),
                }).await;

                matches!(s.system_state, SystemState::HomelabActive | SystemState::Unstable)
            };

            if should_migrate {
                let state = state.clone();
                let registry = registry.clone();
                tokio::spawn(async move {
                    orchestrator::migrate_to_pc(&state, &registry).await;
                });
            }
        }
        Some(agent_message::Payload::Heartbeat(hb)) => {
            let mut s = state.write().await;
            s.last_heartbeat = Some(Instant::now());
            if let Some(ref info) = hb.server_info {
                let player_count = info.player_count;
                s.last_server_info = Some(*info);
                let hostname = s.agent_hostname.clone().unwrap_or_default();
                drop(s);
                registry.read().await.dispatch(&HookPoint::AgentHeartbeat {
                    hostname,
                    player_count,
                }).await;
            }
        }
        Some(agent_message::Payload::ServerReady(ready)) => {
            info!(port = ready.port, pid = ready.pid, "Agent reports server ready");
            if let Some(tx) = state.write().await.pending_server_ready.take() {
                let _ = tx.send(*ready);
            }
        }
        Some(agent_message::Payload::ServerStopped(stopped)) => {
            info!(exit_code = stopped.exit_code, graceful = stopped.was_graceful, "Agent reports server stopped");
            if let Some(tx) = state.write().await.pending_server_stopped.take() {
                let _ = tx.send(*stopped);
            }
            let hostname = state.read().await.agent_hostname.clone().unwrap_or_default();
            registry.read().await.dispatch(&HookPoint::ServerStopped {
                node: hostname,
                exit_code: stopped.exit_code,
                graceful: stopped.was_graceful,
            }).await;
        }
        Some(agent_message::Payload::SyncComplete(sync)) => {
            if let Some(ref result) = sync.result {
                info!(bytes = result.bytes_transferred, success = result.success, "Sync complete");
            }
            if let Some(tx) = state.write().await.pending_sync_complete.take() {
                let _ = tx.send(sync.clone());
            }
        }
        Some(agent_message::Payload::PermissionValidationResult(result)) => {
            info!(success = result.success, files_checked = result.files_checked, "Permission validation result");
            if let Some(tx) = state.write().await.pending_permission_validation.take() {
                let _ = tx.send(result.clone());
            }
        }
        Some(agent_message::Payload::ShuttingDown(shutdown)) => {
            let time_remaining_ms = shutdown.time_remaining_ms;
            warn!(reason = %shutdown.reason, time_remaining_ms, "Agent shutting down gracefully");
            {
                let mut s = state.write().await;
                s.agent_shutting_down = true;
                s.record_event("agent_shutting_down", &format!("reason={}", shutdown.reason));
            }

            // Spawn a task that waits for ServerStopped, then syncs, then acks.
            // The agent drives its own MC stop, so we just wait for confirmation.
            if state.read().await.system_state == SystemState::PcActive {
                let state = state.clone();
                let registry = registry.clone();
                tokio::spawn(async move {
                    // Wait for the agent to report ServerStopped
                    let (tx, rx) = tokio::sync::oneshot::channel::<ServerStopped>();
                    state.write().await.pending_server_stopped = Some(tx);

                    let wait_timeout = Duration::from_millis(
                        time_remaining_ms.saturating_sub(3000).max(5000),
                    );
                    match tokio::time::timeout(wait_timeout, rx).await {
                        Ok(Ok(stopped)) => {
                            info!(
                                exit_code = stopped.exit_code,
                                graceful = stopped.was_graceful,
                                "Agent confirmed server stopped — starting sync"
                            );
                        }
                        Ok(Err(_)) => {
                            warn!("ServerStopped channel dropped — syncing anyway");
                        }
                        Err(_) => {
                            warn!("Timed out waiting for ServerStopped — syncing anyway");
                        }
                    }

                    // Rsync PC → homelab while the PC is still alive
                    let (config, agent_os) = {
                        let s = state.read().await;
                        (s.config.clone(), s.agent_os.clone())
                    };
                    let rsync_runner = orchestrator::build_rsync_runner(&config, agent_os.as_deref());
                    let source = orchestrator::remote_rsync_path(&config);
                    let dest = orchestrator::local_rsync_path(&config);
                    info!(%source, %dest, "Shutdown sync: PC → homelab");

                    let sync_ok = match rsync_runner.sync(&source, &dest, true).await {
                        Ok(result) => {
                            info!(bytes = result.bytes_transferred, duration_ms = result.duration_ms, "Shutdown sync complete");
                            let mut s = state.write().await;
                            s.last_successful_sync = Some(chrono::Utc::now());
                            s.sync_failure_reason = None;
                            s.shutdown_sync_completed = true;
                            drop(s);
                            registry.read().await.dispatch(
                                &nomad_core::events::HookPoint::PostSync {
                                    bytes_transferred: result.bytes_transferred,
                                    duration_ms: result.duration_ms,
                                },
                            ).await;

                            // Validate local permissions after sync
                            match nomad_sync::validate::validate_permissions(&config.minecraft.server_dir).await {
                                Ok(v) if v.failures.is_empty() => {
                                    info!(files_checked = v.files_checked, "Permission validation passed");
                                    true
                                }
                                Ok(v) => {
                                    let reason = format!(
                                        "Permission validation failed: {}/{} files inaccessible",
                                        v.failures.len(), v.files_checked,
                                    );
                                    warn!(%reason, "Post-sync permission validation failed");
                                    state.write().await.sync_failure_reason = Some(reason);
                                    false
                                }
                                Err(e) => {
                                    warn!(error = %e, "Permission validation error");
                                    state.write().await.sync_failure_reason = Some(e.to_string());
                                    false
                                }
                            }
                        }
                        Err(e) => {
                            warn!(error = %e, "Shutdown sync failed");
                            state.write().await.sync_failure_reason = Some(e.to_string());
                            false
                        }
                    };

                    // Ack to agent so it can exit
                    let s = state.read().await;
                    let ack = CoordinatorMessage {
                        payload: Some(coordinator_message::Payload::ShutdownAck(ShutdownAck {
                            sync_complete: sync_ok,
                        })),
                    };
                    if let Err(e) = s.send_to_agent(ack).await {
                        warn!(error = %e, "Failed to send ShutdownAck (agent may have already disconnected)");
                    }
                });
            }
        }
        Some(agent_message::Payload::LinkSpeedReport(report)) => {
            if let Some(ref result) = report.result {
                info!(bandwidth = result.bandwidth_bytes_per_sec, latency_us = result.latency_us, "Link speed report");
                state.write().await.last_link_speed = Some(*result);
                registry.read().await.dispatch(&HookPoint::LinkSpeedMeasured {
                    bandwidth_bps: result.bandwidth_bytes_per_sec,
                    latency_us: result.latency_us,
                }).await;
            }
        }
        None => {}
    }
}

// === Control Service ===

pub struct ControlServiceImpl {
    state: Arc<RwLock<CoordinatorState>>,
    registry: Arc<RwLock<PluginRegistry>>,
}

fn map_state(s: SystemState) -> nomad_proto::nomad::v1::SystemState {
    match s {
        SystemState::HomelabActive => nomad_proto::nomad::v1::SystemState::HomelabActive,
        SystemState::MigratingToPc => nomad_proto::nomad::v1::SystemState::MigratingToPc,
        SystemState::PcActive => nomad_proto::nomad::v1::SystemState::PcActive,
        SystemState::MigratingToHomelab => nomad_proto::nomad::v1::SystemState::MigratingToHomelab,
        SystemState::Unstable => nomad_proto::nomad::v1::SystemState::Unstable,
    }
}

#[tonic::async_trait]
impl ControlService for ControlServiceImpl {
    async fn get_status(
        &self,
        _request: Request<GetStatusRequest>,
    ) -> Result<Response<GetStatusResponse>, Status> {
        let s = self.state.read().await;

        let checks = match s.system_state {
            SystemState::PcActive | SystemState::MigratingToHomelab => {
                nomad_core::preflight::coordinator_base_checks(
                    &s.config.sync.rsync_binary,
                    &s.config.proxy.velocity_command_addr,
                )
            }
            _ => {
                let rcon_addr = format!("127.0.0.1:{}", s.config.minecraft.rcon_port);
                nomad_core::preflight::coordinator_checks(
                    &s.config.sync.rsync_binary,
                    &s.config.proxy.velocity_command_addr,
                    &rcon_addr,
                )
            }
        };
        let tools: Vec<ToolCheck> = checks.into_iter().map(|c| ToolCheck {
            name: c.name,
            available: c.available,
            version: c.version,
            path: c.path,
            error: c.error,
        }).collect();

        // Convert state_changed_at to prost Timestamp
        let state_since = s.state_changed_at.map(|dt| {
            prost_types::Timestamp::from(std::time::SystemTime::from(dt))
        });

        // Build active_server from agent heartbeat data or homelab process
        let active_server = if s.agent_connected {
            s.last_server_info
        } else {
            // For homelab, build ServerInfo from local process manager
            let mut mc = s.homelab_mc.lock().await;
            let running = mc.is_running();
            let status = if running {
                McServerStatus::Running
            } else {
                McServerStatus::Stopped
            };
            let pid = mc.pid().map(|p| p as i32);
            let port = if running { Some(s.config.minecraft.server_port as u32) } else { None };
            Some(ServerInfo {
                status: status.into(),
                player_count: None,
                max_players: None,
                pid,
                port,
            })
        };

        let last_link_speed = s.last_link_speed;
        let agent_version = s.agent_version.clone();
        let agent_os = s.agent_os.clone();
        let last_heartbeat_ms = s.last_heartbeat.map(|t| t.elapsed().as_millis() as u64);
        let state_val = map_state(s.system_state).into();
        let agent_connected = s.agent_connected;
        let agent_hostname = s.agent_hostname.clone();
        let last_sync_time = s.last_successful_sync.map(|t| t.to_rfc3339());
        let sync_error = s.sync_failure_reason.clone();

        // Query Velocity proxy for status (best-effort, don't fail if unavailable)
        let velocity_addr = s.config.proxy.velocity_command_addr.clone();
        drop(s); // Release lock before network call

        let (proxy_status, active_backend, proxy_player_count) =
            match velocity_addr.parse::<SocketAddr>() {
                Ok(addr) => {
                    match VelocityClient::new(addr).get_status().await {
                        Ok(VelocityResponse::Status { active_backend, player_count, status }) => {
                            (Some(format!("{status:?}").to_lowercase()), Some(active_backend), Some(player_count))
                        }
                        _ => (None, None, None),
                    }
                }
                Err(_) => (None, None, None),
            };

        Ok(Response::new(GetStatusResponse {
            state: state_val,
            state_since,
            agent_connected,
            agent_hostname,
            active_server,
            last_link_speed,
            tools,
            last_sync_time,
            sync_error,
            proxy_status,
            active_backend,
            proxy_player_count,
            agent_version,
            agent_os,
            last_heartbeat_ms,
        }))
    }

    async fn force_migrate(
        &self,
        request: Request<ForceMigrateRequest>,
    ) -> Result<Response<ForceMigrateResponse>, Status> {
        let target = request.into_inner().target();
        info!(?target, "Force migrate requested");

        let current = self.state.read().await.system_state;

        match target {
            MigrateTarget::Homelab if current == SystemState::PcActive => {
                let state = self.state.clone();
                let registry = self.registry.clone();
                tokio::spawn(async move {
                    orchestrator::migrate_to_homelab(&state, &registry, true, false).await;
                });
                Ok(Response::new(ForceMigrateResponse {
                    accepted: true,
                    message: "Migration to homelab initiated".into(),
                }))
            }
            MigrateTarget::Pc if matches!(current, SystemState::HomelabActive | SystemState::Unstable) => {
                if !self.state.read().await.agent_connected {
                    return Ok(Response::new(ForceMigrateResponse {
                        accepted: false,
                        message: "Cannot migrate to PC: no agent connected".into(),
                    }));
                }
                let state = self.state.clone();
                let registry = self.registry.clone();
                tokio::spawn(async move {
                    orchestrator::migrate_to_pc(&state, &registry).await;
                });
                Ok(Response::new(ForceMigrateResponse {
                    accepted: true,
                    message: "Migration to PC initiated".into(),
                }))
            }
            _ => Ok(Response::new(ForceMigrateResponse {
                accepted: false,
                message: format!("Cannot migrate to {target:?} from {current}"),
            })),
        }
    }

    async fn force_sync(
        &self,
        _request: Request<ForceSyncRequest>,
    ) -> Result<Response<ForceSyncResponse>, Status> {
        info!("Force sync requested");

        let s = self.state.read().await;
        let current = s.system_state;
        if !matches!(current, SystemState::PcActive | SystemState::Unstable) {
            return Ok(Response::new(ForceSyncResponse {
                accepted: false,
                message: format!("Sync only available in PC_ACTIVE or UNSTABLE state (current: {current})"),
            }));
        }

        let config = s.config.clone();
        let agent_os = s.agent_os.clone();
        drop(s);

        let state = self.state.clone();
        let registry = self.registry.clone();
        tokio::spawn(async move {
            let runner = orchestrator::build_rsync_runner(&config, agent_os.as_deref());
            let source = orchestrator::remote_rsync_path(&config);
            let dest = orchestrator::local_rsync_path(&config);
            match runner.sync(&source, &dest, true).await {
                Ok(r) => {
                    info!(bytes = r.bytes_transferred, "Manual sync complete");
                    let mut s = state.write().await;
                    s.last_successful_sync = Some(chrono::Utc::now());
                    s.sync_failure_reason = None;
                    let current = s.system_state;
                    drop(s);

                    // If Unstable, resolve it and start homelab MC
                    if current == SystemState::Unstable {
                        let reg = registry.read().await;
                        let mut s = state.write().await;
                        let _ = s.transition(&nomad_core::state::Trigger::SyncResolved, &reg).await;
                        drop(s);
                        drop(reg);
                        orchestrator::ensure_homelab_running(&state, &registry).await;
                        info!("Sync resolved — now HOMELAB_ACTIVE");
                    }
                }
                Err(e) => warn!(error = %e, "Manual sync failed"),
            }
        });

        Ok(Response::new(ForceSyncResponse {
            accepted: true,
            message: "Background sync initiated".into(),
        }))
    }

    async fn get_events(
        &self,
        request: Request<GetEventsRequest>,
    ) -> Result<Response<GetEventsResponse>, Status> {
        let limit = request.into_inner().limit as usize;
        let s = self.state.read().await;
        let events: Vec<Event> = s.events.iter().rev()
            .take(if limit == 0 { 50 } else { limit })
            .cloned()
            .collect();
        Ok(Response::new(GetEventsResponse { events }))
    }

    type WatchEventsStream = Pin<Box<dyn Stream<Item = Result<Event, Status>> + Send + 'static>>;

    async fn watch_events(
        &self,
        _request: Request<GetEventsRequest>,
    ) -> Result<Response<Self::WatchEventsStream>, Status> {
        let (_tx, rx) = mpsc::channel::<Result<Event, Status>>(32);
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn send_console_command(
        &self,
        request: Request<SendConsoleCommandRequest>,
    ) -> Result<Response<SendConsoleCommandResponse>, Status> {
        let command = request.into_inner().command;
        info!(command = %command, "Console command requested");

        let (current, homelab_mc, agent_tx) = {
            let s = self.state.read().await;
            (s.system_state, s.homelab_mc.clone(), s.agent_tx.clone())
        };

        match current {
            // Homelab MC is the active server — write directly to its stdin.
            SystemState::HomelabActive
            | SystemState::MigratingToPc
            | SystemState::Unstable => {
                let mut mc = homelab_mc.lock().await;
                match mc.send_command(&command).await {
                    Ok(()) => Ok(Response::new(SendConsoleCommandResponse {
                        accepted: true,
                        message: "Command sent to homelab MC".into(),
                    })),
                    Err(e) => Ok(Response::new(SendConsoleCommandResponse {
                        accepted: false,
                        message: format!("Failed: {e}"),
                    })),
                }
            }
            // PC MC is the active server — forward to the agent over the gRPC stream.
            SystemState::PcActive | SystemState::MigratingToHomelab => match agent_tx {
                Some(tx) => {
                    let msg = Ok(CoordinatorMessage {
                        payload: Some(coordinator_message::Payload::ConsoleCommand(
                            ConsoleCommand { command },
                        )),
                    });
                    if tx.send(msg).await.is_ok() {
                        Ok(Response::new(SendConsoleCommandResponse {
                            accepted: true,
                            message: "Command forwarded to agent MC".into(),
                        }))
                    } else {
                        Ok(Response::new(SendConsoleCommandResponse {
                            accepted: false,
                            message: "Agent channel closed".into(),
                        }))
                    }
                }
                None => Ok(Response::new(SendConsoleCommandResponse {
                    accepted: false,
                    message: "No agent connected".into(),
                })),
            },
        }
    }

    async fn graceful_shutdown(
        &self,
        _request: Request<GracefulShutdownRequest>,
    ) -> Result<Response<GracefulShutdownResponse>, Status> {
        info!("Graceful shutdown requested");

        let (current, agent_connected) = {
            let s = self.state.read().await;
            (s.system_state, s.agent_connected)
        };

        if current != SystemState::PcActive {
            return Ok(Response::new(GracefulShutdownResponse {
                accepted: false,
                message: format!("Cannot graceful shutdown: state is {current}, expected PC_ACTIVE"),
            }));
        }

        if !agent_connected {
            return Ok(Response::new(GracefulShutdownResponse {
                accepted: false,
                message: "Cannot graceful shutdown: no agent connected".into(),
            }));
        }

        let state = self.state.clone();
        let registry = self.registry.clone();
        tokio::spawn(async move {
            orchestrator::graceful_agent_shutdown(&state, &registry).await;
        });

        let warning_secs = self.state.read().await.config.agent.migration_warning_secs;
        Ok(Response::new(GracefulShutdownResponse {
            accepted: true,
            message: format!("Graceful shutdown initiated ({warning_secs}s warning countdown)"),
        }))
    }

    async fn reset(
        &self,
        _request: Request<ResetRequest>,
    ) -> Result<Response<ResetResponse>, Status> {
        info!("Reset requested — recovering to HomelabActive");

        let state = self.state.clone();
        let registry = self.registry.clone();
        tokio::spawn(async move {
            orchestrator::ensure_homelab_running(&state, &registry).await;
            let reg = registry.read().await;
            let mut s = state.write().await;
            s.sync_failure_reason = None;
            let _ = s.transition(&nomad_core::state::Trigger::Reset, &reg).await;
            info!("Reset complete: now HOMELAB_ACTIVE");
        });

        Ok(Response::new(ResetResponse {
            accepted: true,
            message: "Reset initiated — recovering to HomelabActive".into(),
        }))
    }

    async fn refresh_proxy(
        &self,
        _request: Request<RefreshProxyRequest>,
    ) -> Result<Response<RefreshProxyResponse>, Status> {
        info!("Refresh proxy requested");

        let (system_state, config) = {
            let s = self.state.read().await;
            (s.system_state, s.config.clone())
        };

        match orchestrator::refresh_proxy(&config, system_state).await {
            Ok(msg) => {
                info!(%msg, "Proxy refresh succeeded");
                Ok(Response::new(RefreshProxyResponse {
                    accepted: true,
                    message: msg,
                }))
            }
            Err(e) => {
                warn!(error = %e, "Proxy refresh failed");
                Ok(Response::new(RefreshProxyResponse {
                    accepted: false,
                    message: format!("Proxy refresh failed: {e}"),
                }))
            }
        }
    }
}

// === Server startup ===

pub async fn run_agent_server(
    addr: SocketAddr,
    state: Arc<RwLock<CoordinatorState>>,
    registry: Arc<RwLock<PluginRegistry>>,
) -> Result<()> {
    let svc = AgentServiceImpl { state, registry };
    tonic::transport::Server::builder()
        .add_service(AgentServiceServer::new(svc))
        .serve(addr)
        .await?;
    Ok(())
}

pub async fn run_control_server(
    addr: SocketAddr,
    state: Arc<RwLock<CoordinatorState>>,
    registry: Arc<RwLock<PluginRegistry>>,
) -> Result<()> {
    let svc = ControlServiceImpl { state, registry };
    tonic::transport::Server::builder()
        .add_service(ControlServiceServer::new(svc))
        .serve(addr)
        .await?;
    Ok(())
}
