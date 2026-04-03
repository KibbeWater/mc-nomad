use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::Parser;
use tokio::sync::RwLock;
use tracing::{info, warn};

mod grpc_server;
pub(crate) mod orchestrator;
pub(crate) mod state_persist;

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

    let shared_state = Arc::new(RwLock::new(
        orchestrator::CoordinatorState::new(state, config.clone()),
    ));

    // Initialize plugin registry
    let registry = Arc::new(RwLock::new(nomad_plugin::registry::PluginRegistry::new()));

    // Check Velocity health on startup
    {
        let addr_str = &config.proxy.velocity_command_addr;
        if let Ok(addr) = addr_str.parse::<SocketAddr>() {
            let client = nomad_proxy::VelocityClient::new(addr);
            match client.get_status().await {
                Ok(_) => info!("Velocity plugin is reachable"),
                Err(e) => warn!(error = %e, "Velocity plugin is not reachable — player routing may not work"),
            }
        }
    }

    // Start heartbeat monitor
    let hb_state = shared_state.clone();
    let hb_registry = registry.clone();
    let hb_timeout = config.agent.heartbeat_timeout_secs;
    tokio::spawn(async move {
        heartbeat_monitor(hb_state, hb_registry, hb_timeout).await;
    });

    // Start periodic background sync
    let sync_state = shared_state.clone();
    let sync_registry = registry.clone();
    let sync_interval = config.sync.periodic_sync_interval_secs;
    tokio::spawn(async move {
        periodic_background_sync(sync_state, sync_registry, sync_interval).await;
    });

    // Start gRPC servers
    let agent_addr: SocketAddr = config.grpc.agent_listen.parse()?;
    let control_addr: SocketAddr = config.grpc.control_listen.parse()?;

    info!(%agent_addr, %control_addr, "Starting gRPC servers");

    let agent_state = shared_state.clone();
    let agent_registry = registry.clone();
    let agent_server = tokio::spawn(async move {
        grpc_server::run_agent_server(agent_addr, agent_state, agent_registry).await
    });

    let control_state = shared_state.clone();
    let control_registry = registry.clone();
    let control_server = tokio::spawn(async move {
        grpc_server::run_control_server(control_addr, control_state, control_registry).await
    });

    tokio::select! {
        r = agent_server => { r??; }
        r = control_server => { r??; }
    }

    Ok(())
}

/// Background task that monitors agent heartbeats and triggers failover on timeout.
async fn heartbeat_monitor(
    state: Arc<RwLock<orchestrator::CoordinatorState>>,
    registry: Arc<RwLock<nomad_plugin::registry::PluginRegistry>>,
    timeout_secs: u64,
) {
    let check_interval = Duration::from_secs(timeout_secs / 3);
    let timeout = Duration::from_secs(timeout_secs);

    loop {
        tokio::time::sleep(check_interval).await;

        let should_failover = {
            let s = state.read().await;
            if !s.agent_connected {
                continue;
            }
            if s.system_state != nomad_core::state::SystemState::PcActive {
                continue;
            }

            match s.last_heartbeat {
                Some(last) if last.elapsed() > timeout => true,
                _ => false,
            }
        };

        if should_failover {
            warn!("Agent heartbeat timeout — triggering failover to homelab");

            // Mark agent as disconnected
            {
                let mut s = state.write().await;
                s.agent_connected = false;
                s.agent_tx = None;
            }

            orchestrator::migrate_to_homelab(&state, &registry, false).await;
        }
    }
}

/// Background task that periodically syncs the PC's world data to the homelab
/// while in PC_ACTIVE state. Minimizes data loss on ungraceful PC shutdown.
async fn periodic_background_sync(
    state: Arc<RwLock<orchestrator::CoordinatorState>>,
    registry: Arc<RwLock<nomad_plugin::registry::PluginRegistry>>,
    interval_secs: u64,
) {
    let interval = Duration::from_secs(interval_secs);

    loop {
        tokio::time::sleep(interval).await;

        let (should_sync, config, agent_hostname) = {
            let s = state.read().await;
            if s.system_state != nomad_core::state::SystemState::PcActive || !s.agent_connected {
                continue;
            }
            (
                true,
                s.config.clone(),
                s.agent_hostname.clone().unwrap_or_default(),
            )
        };

        if !should_sync || agent_hostname.is_empty() {
            continue;
        }

        info!("Starting periodic background sync (PC → homelab)");

        // Send save-all via RCON to the PC's MC server (through the agent's RCON)
        // For background sync we do rsync while server is running (best-effort)
        let runner = orchestrator::build_rsync_runner(&config);
        let source = format!(
            "{agent_hostname}:{}/",
            config.minecraft.server_dir.display()
        );
        let dest = format!("{}/", config.minecraft.server_dir.display());

        match runner.sync(&source, &dest, false).await {
            Ok(result) => {
                info!(
                    bytes = result.bytes_transferred,
                    duration_ms = result.duration_ms,
                    "Periodic background sync complete"
                );
                registry.read().await.dispatch(
                    &nomad_core::events::HookPoint::PostSync {
                        bytes_transferred: result.bytes_transferred,
                        duration_ms: result.duration_ms,
                    },
                ).await;
            }
            Err(e) => {
                warn!(error = %e, "Periodic background sync failed");
            }
        }
    }
}
