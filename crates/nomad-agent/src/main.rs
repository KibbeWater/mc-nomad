use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use clap::Parser;
use tokio::sync::Mutex;
use tracing::info;

mod executor;
mod grpc_client;
mod shutdown;

use executor::Executor;

#[derive(Parser)]
#[command(name = "nomad-agent", about = "mc-nomad agent service")]
struct Cli {
    /// Path to the agent config file
    #[arg(short, long, default_value = "agent.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .compact()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cli = Cli::parse();

    let config_str = tokio::fs::read_to_string(&cli.config).await?;
    let config: nomad_core::config::AgentNodeConfig = toml::from_str(&config_str)?;

    info!(
        coordinator = %config.general.coordinator_address,
        "Starting mc-nomad agent"
    );

    // Set up OS shutdown hook
    let shutdown_token = shutdown::register_shutdown_hook();

    // Create executor once so MC server state persists across reconnections
    let executor = Arc::new(Mutex::new(Executor::new(&config)));

    // Connect to coordinator with automatic reconnection
    let coordinator_addr = format!("http://{}", config.general.coordinator_address);
    grpc_client::run_agent_loop(&coordinator_addr, &config, shutdown_token, executor).await?;

    info!("Agent shutdown complete");
    Ok(())
}
