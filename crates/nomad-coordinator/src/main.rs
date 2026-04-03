use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use tokio::sync::{Mutex, RwLock};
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
        .compact()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cli = Cli::parse();

    let config_str = tokio::fs::read_to_string(&cli.config).await?;
    let config: nomad_core::config::CoordinatorConfig = toml::from_str(&config_str)?;

    info!("Starting mc-nomad coordinator");

    // Load persisted state (with recovery from stale migration states)
    let (state, last_sync) = state_persist::load_state(&config.general.state_file).await;
    info!(%state, "Loaded state");

    // Create persistent homelab MC process manager
    let homelab_mc = Arc::new(Mutex::new(
        nomad_process::manager::McProcessManager::new(
            config.minecraft.server_dir.clone(),
            config.minecraft.start_command.clone(),
        ),
    ));

    let shared_state = Arc::new(RwLock::new(orchestrator::CoordinatorState::new(
        state,
        config.clone(),
        homelab_mc,
    )));

    // Restore sync tracking
    if let Some(sync_time) = last_sync {
        shared_state.write().await.last_successful_sync = Some(sync_time);
    }

    // Initialize plugin registry
    let registry = Arc::new(RwLock::new(nomad_plugin::registry::PluginRegistry::new()));

    // Check Velocity health
    if let Ok(addr) = config.proxy.velocity_command_addr.parse::<SocketAddr>() {
        let client = nomad_proxy::VelocityClient::new(addr);
        match client.get_status().await {
            Ok(_) => info!("Velocity plugin is reachable"),
            Err(e) => warn!(error = %e, "Velocity plugin not reachable"),
        }
    }

    // Startup recovery: ensure homelab MC is running for appropriate states
    {
        let current = shared_state.read().await.system_state;
        match current {
            nomad_core::state::SystemState::HomelabActive => {
                info!("Startup: ensuring homelab MC is running");
                orchestrator::ensure_homelab_running(&shared_state, &registry).await;
            }
            nomad_core::state::SystemState::Unstable => {
                info!("Startup: Unstable — stopping any MC, rejecting player connections");
                let (config, homelab_mc) = {
                    let s = shared_state.read().await;
                    (s.config.clone(), s.homelab_mc.clone())
                };
                orchestrator::enter_unstable_pub(&config, &homelab_mc).await;
            }
            nomad_core::state::SystemState::PcActive => {
                info!("Startup: PcActive — waiting for agent to reconnect");
                // If agent doesn't reconnect within timeout, recover to homelab
                let recovery_state = shared_state.clone();
                let recovery_registry = registry.clone();
                let timeout = config.agent.heartbeat_timeout_secs;
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(timeout)).await;
                    let s = recovery_state.read().await;
                    if !s.agent_connected && s.system_state == nomad_core::state::SystemState::PcActive {
                        drop(s);
                        warn!("Agent did not reconnect after restart — recovering to homelab");
                        orchestrator::ensure_homelab_running(&recovery_state, &recovery_registry).await;
                        let reg = recovery_registry.read().await;
                        let mut s = recovery_state.write().await;
                        let _ = s.transition(
                            &nomad_core::state::Trigger::Reset,
                            &reg,
                        ).await;
                    }
                });
            }
            _ => {
                // MigratingToPc / MigratingToHomelab already handled by load_state recovery
                info!("Startup: ensuring homelab MC is running");
                orchestrator::ensure_homelab_running(&shared_state, &registry).await;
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
        _ = wait_for_shutdown_signal() => {
            info!("Shutdown signal received — stopping coordinator");
        }
    }

    // Graceful shutdown: save and stop homelab MC if running
    {
        let s = shared_state.read().await;
        let homelab_mc = s.homelab_mc.clone();
        let rcon_port = s.config.minecraft.rcon_port;
        let rcon_password = s.config.minecraft.rcon_password.clone();
        let save_timeout = s.config.minecraft.save_timeout_secs;
        drop(s);

        let mut mc = homelab_mc.lock().await;
        if mc.is_running() {
            info!("Saving and stopping homelab MC server...");

            // Try RCON save-all + stop first
            let rcon_addr: SocketAddr = ([127, 0, 0, 1], rcon_port).into();
            let rcon_ok = match nomad_rcon::RconClient::connect(rcon_addr, &rcon_password).await {
                Ok(mut rcon) => {
                    let _ = rcon.command("save-all flush").await;
                    info!("Sent save-all flush via RCON, waiting for save...");
                    tokio::time::sleep(Duration::from_secs(save_timeout.min(30))).await;
                    let _ = rcon.command("stop").await;
                    true
                }
                Err(e) => {
                    warn!(error = %e, "RCON unavailable, falling back to stdin");
                    false
                }
            };

            if !rcon_ok {
                let _ = mc.send_command("save-all").await;
                tokio::time::sleep(Duration::from_secs(5)).await;
                let _ = mc.send_command("stop").await;
            }

            // Wait for the MC process to exit
            match mc.stop(Duration::from_secs(30)).await {
                Ok(_) => info!("Homelab MC server stopped"),
                Err(e) => warn!(error = %e, "Error stopping homelab MC"),
            }
        }
    }

    info!("Coordinator shutdown complete");
    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("failed to register SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }

    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to register ctrl-c handler");
    }
}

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
            if s.agent_shutting_down {
                // Agent is in graceful shutdown — don't treat stale heartbeats as failure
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
            {
                let mut s = state.write().await;
                s.agent_connected = false;
                s.agent_tx = None;
            }
            orchestrator::migrate_to_homelab(&state, &registry, false, false).await;
        }
    }
}

async fn periodic_background_sync(
    state: Arc<RwLock<orchestrator::CoordinatorState>>,
    registry: Arc<RwLock<nomad_plugin::registry::PluginRegistry>>,
    interval_secs: u64,
) {
    let interval = Duration::from_secs(interval_secs);

    loop {
        tokio::time::sleep(interval).await;

        let config = {
            let s = state.read().await;
            if s.system_state != nomad_core::state::SystemState::PcActive || !s.agent_connected {
                continue;
            }
            s.config.clone()
        };

        info!("Starting periodic background sync (PC → homelab)");

        let runner = orchestrator::build_rsync_runner(&config);
        let source = orchestrator::remote_rsync_path(&config);
        let dest = orchestrator::local_rsync_path(&config);

        match runner.sync(&source, &dest, false).await {
            Ok(result) => {
                info!(bytes = result.bytes_transferred, duration_ms = result.duration_ms, "Periodic sync complete");
                state.write().await.last_successful_sync = Some(chrono::Utc::now());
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
