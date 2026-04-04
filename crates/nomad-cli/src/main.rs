use anyhow::Result;
use clap::{Parser, Subcommand};
use tonic::Request;

use nomad_proto::nomad::v1::control_service_client::ControlServiceClient;
use nomad_proto::nomad::v1::*;

#[derive(Parser)]
#[command(name = "nomad-cli", about = "mc-nomad command-line interface", arg_required_else_help = true)]
struct Cli {
    /// Coordinator control address
    #[arg(short, long, default_value = "http://127.0.0.1:9801")]
    addr: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Show current system status and tool health
    Status,
    /// Force a migration to a target node
    Migrate {
        /// Target: "homelab" or "pc"
        target: String,
    },
    /// Force a sync operation (resolves Unstable state)
    Sync,
    /// Show recent events
    Events {
        /// Number of events to show
        #[arg(short, long, default_value = "20")]
        limit: u32,
    },
    /// Send a command to the active Minecraft server's console
    Console {
        /// Command to send (e.g. "say Hello world", "list", "stop")
        command: String,
    },
    /// Check local tool availability (no coordinator needed)
    Check {
        /// rsync binary path
        #[arg(long, default_value = "rsync")]
        rsync: String,
        /// Coordinator address to check connectivity
        #[arg(long)]
        coordinator: Option<String>,
    },
    /// Force reset to HomelabActive (starts homelab MC, clears errors)
    Reset,
    /// Gracefully shut down the PC server (warns players, syncs, recovers homelab)
    Shutdown,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    if let Commands::Check { rsync, coordinator } = &cli.command {
        run_local_checks(rsync, coordinator.as_deref());
        return Ok(());
    }

    let mut client = ControlServiceClient::connect(cli.addr).await?;

    match cli.command {
        Commands::Status => {
            let resp = client
                .get_status(Request::new(GetStatusRequest {}))
                .await?
                .into_inner();

            let state = SystemState::try_from(resp.state)
                .map(|s| format!("{s:?}"))
                .unwrap_or_else(|_| "UNKNOWN".to_string());

            println!("State:           {state}");
            println!("Agent connected: {}", resp.agent_connected);
            if let Some(hostname) = resp.agent_hostname {
                println!("Agent hostname:  {hostname}");
            }

            if let Some(ref sync_time) = resp.last_sync_time {
                println!("Last sync:       {sync_time}");
            } else {
                println!("Last sync:       never");
            }
            if let Some(ref sync_error) = resp.sync_error {
                println!("Sync error:      {sync_error}");
            }

            if !resp.tools.is_empty() {
                println!();
                println!("Tools (coordinator):");
                for tool in &resp.tools {
                    let icon = if tool.available { "+" } else { "!" };
                    let detail = if tool.available {
                        tool.version.as_deref().unwrap_or("ok")
                    } else {
                        tool.error.as_deref().unwrap_or("unavailable")
                    };
                    println!("  [{icon}] {:<20} {detail}", tool.name);
                }
            }
        }
        Commands::Migrate { target } => {
            let target_enum = match target.to_lowercase().as_str() {
                "homelab" => MigrateTarget::Homelab,
                "pc" => MigrateTarget::Pc,
                _ => {
                    eprintln!("Invalid target: {target}. Use 'homelab' or 'pc'.");
                    std::process::exit(1);
                }
            };
            let resp = client
                .force_migrate(Request::new(ForceMigrateRequest { target: target_enum.into() }))
                .await?
                .into_inner();
            println!("{}: {}", if resp.accepted { "Accepted" } else { "Rejected" }, resp.message);
        }
        Commands::Sync => {
            let resp = client.force_sync(Request::new(ForceSyncRequest {})).await?.into_inner();
            println!("{}: {}", if resp.accepted { "Accepted" } else { "Rejected" }, resp.message);
        }
        Commands::Events { limit } => {
            let resp = client.get_events(Request::new(GetEventsRequest { limit })).await?.into_inner();
            if resp.events.is_empty() {
                println!("No events.");
            } else {
                for event in resp.events {
                    println!("[{}] {}: {}", event.event_type, event.id, event.message);
                }
            }
        }
        Commands::Console { command } => {
            let resp = client
                .send_console_command(Request::new(SendConsoleCommandRequest { command }))
                .await?
                .into_inner();
            println!("{}: {}", if resp.accepted { "Sent" } else { "Failed" }, resp.message);
        }
        Commands::Reset => {
            let resp = client.reset(Request::new(ResetRequest {})).await?.into_inner();
            println!("{}: {}", if resp.accepted { "Accepted" } else { "Rejected" }, resp.message);
        }
        Commands::Shutdown => {
            let resp = client
                .graceful_shutdown(Request::new(GracefulShutdownRequest {}))
                .await?
                .into_inner();
            println!("{}: {}", if resp.accepted { "Accepted" } else { "Rejected" }, resp.message);
        }
        Commands::Check { .. } => unreachable!(),
    }

    Ok(())
}

fn run_local_checks(rsync_binary: &str, coordinator_addr: Option<&str>) {
    use nomad_core::preflight;

    println!("Local tool checks:");
    println!();

    let checks = if let Some(addr) = coordinator_addr {
        preflight::agent_checks(rsync_binary, addr)
    } else {
        vec![
            preflight::check_java(),
            preflight::check_rsync(rsync_binary),
            preflight::check_protoc(),
        ]
    };

    let mut all_ok = true;
    for tool in &checks {
        let icon = if tool.available { "+" } else { "!" };
        if !tool.available { all_ok = false; }
        let detail = if tool.available {
            tool.version.as_deref().unwrap_or("ok")
        } else {
            tool.error.as_deref().unwrap_or("unavailable")
        };
        let path_info = tool.path.as_ref().map(|p| format!(" ({p})")).unwrap_or_default();
        println!("  [{icon}] {:<20} {detail}{path_info}", tool.name);
    }

    println!();
    if all_ok {
        println!("All checks passed.");
    } else {
        println!("Some checks failed. Install missing tools before running.");
        std::process::exit(1);
    }
}
