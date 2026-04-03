use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use tokio::sync::{mpsc, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use tracing::{info, warn};

use nomad_core::events::HookPoint;
use nomad_core::state::SystemState;
use nomad_plugin::registry::PluginRegistry;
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

        // Channel for sending commands to the agent
        let (tx, rx) = mpsc::channel::<Result<CoordinatorMessage, Status>>(32);

        // Store the tx in shared state so the orchestrator can send commands
        {
            let mut s = state.write().await;
            s.agent_tx = Some(tx);
        }

        // Spawn a task to process incoming agent messages
        tokio::spawn(async move {
            while let Some(result) = inbound.next().await {
                match result {
                    Ok(msg) => {
                        handle_agent_message(&state, &registry, &msg).await;
                    }
                    Err(e) => {
                        warn!(error = %e, "Error receiving from agent");
                        break;
                    }
                }
            }

            // Agent disconnected
            let current_state = {
                let mut s = state.write().await;
                s.agent_connected = false;
                s.agent_tx = None;
                let hostname = s.agent_hostname.clone().unwrap_or_default();
                info!(%hostname, "Agent disconnected");

                registry
                    .read()
                    .await
                    .dispatch(&HookPoint::AgentDisconnected {
                        hostname,
                        graceful: true,
                    })
                    .await;

                s.system_state
            };

            // Trigger reverse migration if we were in PcActive
            if current_state == SystemState::PcActive {
                orchestrator::migrate_to_homelab(&state, &registry, true).await;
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
                s.last_heartbeat = Some(Instant::now());

                registry
                    .read()
                    .await
                    .dispatch(&HookPoint::AgentConnected {
                        hostname: hello.hostname.clone(),
                    })
                    .await;

                // Should we migrate?
                s.system_state == SystemState::HomelabActive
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
                let hostname = s.agent_hostname.clone().unwrap_or_default();
                drop(s);

                registry
                    .read()
                    .await
                    .dispatch(&HookPoint::AgentHeartbeat {
                        hostname,
                        player_count,
                    })
                    .await;
            }
        }
        Some(agent_message::Payload::ServerReady(ready)) => {
            info!(port = ready.port, pid = ready.pid, "Agent reports server ready");

            // Complete pending oneshot if the orchestrator is waiting
            let pending = {
                let mut s = state.write().await;
                s.pending_server_ready.take()
            };
            if let Some(tx) = pending {
                let _ = tx.send(ready.clone());
            }
        }
        Some(agent_message::Payload::ServerStopped(stopped)) => {
            info!(
                exit_code = stopped.exit_code,
                graceful = stopped.was_graceful,
                "Agent reports server stopped"
            );

            let pending = {
                let mut s = state.write().await;
                s.pending_server_stopped.take()
            };
            if let Some(tx) = pending {
                let _ = tx.send(stopped.clone());
            }

            let hostname = state.read().await.agent_hostname.clone().unwrap_or_default();
            registry
                .read()
                .await
                .dispatch(&HookPoint::ServerStopped {
                    node: hostname,
                    exit_code: stopped.exit_code,
                    graceful: stopped.was_graceful,
                })
                .await;
        }
        Some(agent_message::Payload::SyncComplete(sync)) => {
            if let Some(ref result) = sync.result {
                info!(
                    bytes = result.bytes_transferred,
                    duration_ms = result.duration_ms,
                    success = result.success,
                    "Sync complete"
                );
            }

            let pending = {
                let mut s = state.write().await;
                s.pending_sync_complete.take()
            };
            if let Some(tx) = pending {
                let _ = tx.send(sync.clone());
            }
        }
        Some(agent_message::Payload::ShuttingDown(shutdown)) => {
            warn!(
                reason = %shutdown.reason,
                time_remaining_ms = shutdown.time_remaining_ms,
                "Agent shutting down"
            );

            // Proactively send StopServer if agent is shutting down
            let should_stop = {
                let s = state.read().await;
                s.system_state == SystemState::PcActive
            };

            if should_stop {
                let s = state.read().await;
                let cmd = CoordinatorMessage {
                    payload: Some(coordinator_message::Payload::StopServer(StopServer {
                        timeout_ms: shutdown.time_remaining_ms.saturating_sub(2000),
                        save_first: true,
                    })),
                };
                let _ = s.send_to_agent(cmd).await;
            }
        }
        Some(agent_message::Payload::LinkSpeedReport(report)) => {
            if let Some(ref result) = report.result {
                info!(
                    bandwidth = result.bandwidth_bytes_per_sec,
                    latency_us = result.latency_us,
                    "Link speed report"
                );

                registry
                    .read()
                    .await
                    .dispatch(&HookPoint::LinkSpeedMeasured {
                        bandwidth_bps: result.bandwidth_bytes_per_sec,
                        latency_us: result.latency_us,
                    })
                    .await;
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

#[tonic::async_trait]
impl ControlService for ControlServiceImpl {
    async fn get_status(
        &self,
        _request: Request<GetStatusRequest>,
    ) -> Result<Response<GetStatusResponse>, Status> {
        let s = self.state.read().await;

        let proto_state = match s.system_state {
            SystemState::HomelabActive => nomad_proto::nomad::v1::SystemState::HomelabActive,
            SystemState::MigratingToPc => nomad_proto::nomad::v1::SystemState::MigratingToPc,
            SystemState::PcActive => nomad_proto::nomad::v1::SystemState::PcActive,
            SystemState::MigratingToHomelab => {
                nomad_proto::nomad::v1::SystemState::MigratingToHomelab
            }
            SystemState::Degraded => nomad_proto::nomad::v1::SystemState::Degraded,
        };

        // Run tool checks
        let rcon_addr = format!("127.0.0.1:{}", s.config.minecraft.rcon_port);
        let checks = nomad_core::preflight::coordinator_checks(
            &s.config.sync.rsync_binary,
            &s.config.proxy.velocity_command_addr,
            &rcon_addr,
        );

        let tools: Vec<ToolCheck> = checks
            .into_iter()
            .map(|c| ToolCheck {
                name: c.name,
                available: c.available,
                version: c.version,
                path: c.path,
                error: c.error,
            })
            .collect();

        Ok(Response::new(GetStatusResponse {
            state: proto_state.into(),
            state_since: None,
            agent_connected: s.agent_connected,
            agent_hostname: s.agent_hostname.clone(),
            active_server: None,
            last_link_speed: None,
            tools,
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
                    orchestrator::migrate_to_homelab(&state, &registry, true).await;
                });
                Ok(Response::new(ForceMigrateResponse {
                    accepted: true,
                    message: "Migration to homelab initiated".into(),
                }))
            }
            MigrateTarget::Pc if current == SystemState::HomelabActive => {
                let agent_connected = self.state.read().await.agent_connected;
                if !agent_connected {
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
        if s.system_state != SystemState::PcActive {
            return Ok(Response::new(ForceSyncResponse {
                accepted: false,
                message: "Sync only available in PC_ACTIVE state".into(),
            }));
        }

        // Trigger a background sync: RCON save-all on PC, rsync PC→homelab
        let config = s.config.clone();
        let agent_hostname = s.agent_hostname.clone().unwrap_or_default();
        drop(s);

        tokio::spawn(async move {
            // RCON save-all to PC's MC server (would need PC's RCON address)
            // For now, rsync directly
            let runner = orchestrator::build_rsync_runner(&config);
            let source = format!(
                "{agent_hostname}:{}/",
                config.minecraft.server_dir.display()
            );
            let dest = format!("{}/", config.minecraft.server_dir.display());
            match runner.sync(&source, &dest, true).await {
                Ok(r) => info!(bytes = r.bytes_transferred, "Manual sync complete"),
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

        let events: Vec<Event> = s
            .events
            .iter()
            .rev()
            .take(if limit == 0 { 50 } else { limit })
            .cloned()
            .collect();

        Ok(Response::new(GetEventsResponse { events }))
    }

    type WatchEventsStream =
        Pin<Box<dyn Stream<Item = Result<Event, Status>> + Send + 'static>>;

    async fn watch_events(
        &self,
        _request: Request<GetEventsRequest>,
    ) -> Result<Response<Self::WatchEventsStream>, Status> {
        let (_tx, rx) = mpsc::channel::<Result<Event, Status>>(32);
        // Event streaming will be connected to the event bus in a future iteration
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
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
