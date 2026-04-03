use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use anyhow::Result;
use tokio::sync::{mpsc, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};
use tracing::{info, warn};

use nomad_plugin::registry::PluginRegistry;
use nomad_proto::nomad::v1::agent_service_server::{AgentService, AgentServiceServer};
use nomad_proto::nomad::v1::control_service_server::{ControlService, ControlServiceServer};
use nomad_proto::nomad::v1::*;

use crate::orchestrator::CoordinatorState;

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

        // Channel for sending commands back to the agent
        let (tx, rx) = mpsc::channel::<Result<CoordinatorMessage, Status>>(32);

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
            let mut s = state.write().await;
            s.agent_connected = false;
            let hostname = s.agent_hostname.take().unwrap_or_default();
            info!(%hostname, "Agent disconnected");

            let hook = nomad_core::events::HookPoint::AgentDisconnected {
                hostname,
                graceful: true,
            };
            registry.read().await.dispatch(&hook).await;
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
            let mut s = state.write().await;
            s.agent_connected = true;
            s.agent_hostname = Some(hello.hostname.clone());

            let hook = nomad_core::events::HookPoint::AgentConnected {
                hostname: hello.hostname.clone(),
            };
            registry.read().await.dispatch(&hook).await;
        }
        Some(agent_message::Payload::Heartbeat(_)) => {
            tracing::trace!("Heartbeat from agent");
        }
        Some(agent_message::Payload::ServerReady(ready)) => {
            info!(port = ready.port, pid = ready.pid, "Agent reports server ready");
        }
        Some(agent_message::Payload::ServerStopped(stopped)) => {
            info!(
                exit_code = stopped.exit_code,
                graceful = stopped.was_graceful,
                "Agent reports server stopped"
            );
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
        }
        Some(agent_message::Payload::ShuttingDown(shutdown)) => {
            warn!(
                reason = %shutdown.reason,
                time_remaining_ms = shutdown.time_remaining_ms,
                "Agent shutting down"
            );
        }
        Some(agent_message::Payload::LinkSpeedReport(report)) => {
            if let Some(ref result) = report.result {
                info!(
                    bandwidth = result.bandwidth_bytes_per_sec,
                    latency_us = result.latency_us,
                    "Link speed report"
                );
            }
        }
        None => {}
    }
}

// === Control Service ===

pub struct ControlServiceImpl {
    state: Arc<RwLock<CoordinatorState>>,
}

#[tonic::async_trait]
impl ControlService for ControlServiceImpl {
    async fn get_status(
        &self,
        _request: Request<GetStatusRequest>,
    ) -> Result<Response<GetStatusResponse>, Status> {
        let s = self.state.read().await;

        let proto_state = match s.system_state {
            nomad_core::state::SystemState::HomelabActive => SystemState::HomelabActive,
            nomad_core::state::SystemState::MigratingToPc => SystemState::MigratingToPc,
            nomad_core::state::SystemState::PcActive => SystemState::PcActive,
            nomad_core::state::SystemState::MigratingToHomelab => SystemState::MigratingToHomelab,
            nomad_core::state::SystemState::Degraded => SystemState::Degraded,
        };

        Ok(Response::new(GetStatusResponse {
            state: proto_state.into(),
            state_since: None,
            agent_connected: s.agent_connected,
            agent_hostname: s.agent_hostname.clone(),
            active_server: None,
            last_link_speed: None,
        }))
    }

    async fn force_migrate(
        &self,
        request: Request<ForceMigrateRequest>,
    ) -> Result<Response<ForceMigrateResponse>, Status> {
        let target = request.into_inner().target();
        info!(?target, "Force migrate requested");

        Ok(Response::new(ForceMigrateResponse {
            accepted: true,
            message: format!("Migration to {target:?} initiated"),
        }))
    }

    async fn force_sync(
        &self,
        _request: Request<ForceSyncRequest>,
    ) -> Result<Response<ForceSyncResponse>, Status> {
        info!("Force sync requested");

        Ok(Response::new(ForceSyncResponse {
            accepted: true,
            message: "Sync initiated".to_string(),
        }))
    }

    async fn get_events(
        &self,
        _request: Request<GetEventsRequest>,
    ) -> Result<Response<GetEventsResponse>, Status> {
        Ok(Response::new(GetEventsResponse { events: vec![] }))
    }

    type WatchEventsStream =
        Pin<Box<dyn Stream<Item = Result<Event, Status>> + Send + 'static>>;

    async fn watch_events(
        &self,
        _request: Request<GetEventsRequest>,
    ) -> Result<Response<Self::WatchEventsStream>, Status> {
        let (_tx, rx) = mpsc::channel::<Result<Event, Status>>(32);
        // TODO: implement event streaming — connect tx to event bus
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
) -> Result<()> {
    let svc = ControlServiceImpl { state };

    tonic::transport::Server::builder()
        .add_service(ControlServiceServer::new(svc))
        .serve(addr)
        .await?;

    Ok(())
}
