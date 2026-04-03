use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use clap::Parser;
use tokio::sync::RwLock;
use tracing::info;

mod grpc_server;
mod orchestrator;
mod state_persist;

#[derive(Parser)]
#[command(name = "nomad-coordinator", about = "mc-nomad coordinator service")]
struct Cli {
    /// Path to the coordinator config file
    #[arg(short, long, default_value = "coordinator.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cli = Cli::parse();

    let config_str = tokio::fs::read_to_string(&cli.config).await?;
    let config: nomad_core::config::CoordinatorConfig = toml::from_str(&config_str)?;

    info!("Starting mc-nomad coordinator");

    // Load persisted state or default
    let state = state_persist::load_state(&config.general.state_file).await;
    info!(%state, "Loaded state");

    let shared_state = Arc::new(RwLock::new(orchestrator::CoordinatorState {
        system_state: state,
        agent_connected: false,
        agent_hostname: None,
        config: config.clone(),
    }));

    // Initialize plugin registry
    let registry = Arc::new(RwLock::new(nomad_plugin::registry::PluginRegistry::new()));

    // Start gRPC server for agent connections
    let agent_addr: SocketAddr = config.grpc.agent_listen.parse()?;
    let control_addr: SocketAddr = config.grpc.control_listen.parse()?;

    info!(%agent_addr, %control_addr, "Starting gRPC servers");

    let agent_state = shared_state.clone();
    let agent_registry = registry.clone();
    let agent_server = tokio::spawn(async move {
        grpc_server::run_agent_server(agent_addr, agent_state, agent_registry).await
    });

    let control_state = shared_state.clone();
    let control_server = tokio::spawn(async move {
        grpc_server::run_control_server(control_addr, control_state).await
    });

    tokio::select! {
        r = agent_server => { r??; }
        r = control_server => { r??; }
    }

    Ok(())
}
