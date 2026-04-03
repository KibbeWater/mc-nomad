use anyhow::Result;
use tokio_stream::StreamExt;
use tonic::Request;
use tracing::{info, warn};

use nomad_core::config::AgentNodeConfig;
use nomad_proto::nomad::v1::agent_service_client::AgentServiceClient;
use nomad_proto::nomad::v1::*;

pub async fn run_agent_loop(coordinator_addr: &str, config: &AgentNodeConfig) -> Result<()> {
    info!(addr = coordinator_addr, "Connecting to coordinator");

    let mut client = AgentServiceClient::connect(coordinator_addr.to_string()).await?;

    let (tx, rx) = tokio::sync::mpsc::channel::<AgentMessage>(32);

    // Send Hello message
    let hello = AgentMessage {
        payload: Some(agent_message::Payload::Hello(Hello {
            agent_version: env!("CARGO_PKG_VERSION").to_string(),
            hostname: gethostname(),
            os: std::env::consts::OS.to_string(),
            capabilities: vec!["rsync".to_string(), "rcon".to_string()],
        })),
    };
    tx.send(hello).await?;

    // Start heartbeat task
    let heartbeat_tx = tx.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(3));
        loop {
            interval.tick().await;
            let hb = AgentMessage {
                payload: Some(agent_message::Payload::Heartbeat(Heartbeat {
                    timestamp: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
                    server_info: None,
                    cpu_usage: None,
                    memory_available_bytes: None,
                })),
            };
            if heartbeat_tx.send(hb).await.is_err() {
                break;
            }
        }
    });

    // Open bidirectional channel
    let outbound = tokio_stream::wrappers::ReceiverStream::new(rx);
    let response = client.channel(Request::new(outbound)).await?;
    let mut inbound = response.into_inner();

    info!("Connected to coordinator, processing commands");

    while let Some(msg) = inbound.next().await {
        match msg {
            Ok(cmd) => {
                match cmd.payload {
                    Some(coordinator_message::Payload::StartServer(_start)) => {
                        info!("Received START_SERVER command");
                        // TODO: start MC server via executor
                    }
                    Some(coordinator_message::Payload::StopServer(_stop)) => {
                        info!("Received STOP_SERVER command");
                        // TODO: stop MC server via executor
                    }
                    Some(coordinator_message::Payload::RunSync(_sync)) => {
                        info!("Received RUN_SYNC command");
                        // TODO: run rsync
                    }
                    Some(coordinator_message::Payload::Ping(_ping)) => {
                        tracing::trace!("Received PING");
                    }
                    Some(coordinator_message::Payload::MeasureLinkSpeed(_speed)) => {
                        info!("Received MEASURE_LINK_SPEED command");
                        // TODO: run speed test
                    }
                    None => {}
                }
            }
            Err(e) => {
                warn!(error = %e, "Error receiving from coordinator");
                break;
            }
        }
    }

    warn!("Connection to coordinator lost");
    Ok(())
}

fn gethostname() -> String {
    hostname::get()
        .map(|h| h.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "unknown".to_string())
}
