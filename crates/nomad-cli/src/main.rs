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
    /// Re-push coordinator state to the Velocity proxy (use after proxy restart)
    RefreshProxy,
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

            // -- System --
            print_section("System");
            print_field("State", &state);
            if let Some(ref ts) = resp.state_since {
                print_field("State duration", &format_duration_since(ts));
            }
            if let Some(ref backend) = resp.active_backend {
                print_field("Active backend", backend);
            }

            // -- Minecraft Server --
            if let Some(ref server) = resp.active_server {
                print_section("Minecraft Server");
                let status = McServerStatus::try_from(server.status)
                    .map(|s| format!("{s:?}"))
                    .unwrap_or_else(|_| "Unknown".to_string());
                print_field("Status", &status);
                if let Some(count) = resp.proxy_player_count {
                    if let Some(max) = server.max_players {
                        print_field("Players", &format!("{count} / {max}"));
                    } else {
                        print_field("Players", &count.to_string());
                    }
                } else if let Some(count) = server.player_count {
                    if let Some(max) = server.max_players {
                        print_field("Players", &format!("{count} / {max}"));
                    } else {
                        print_field("Players", &count.to_string());
                    }
                }
                if let Some(pid) = server.pid {
                    print_field("Server PID", &pid.to_string());
                }
                if let Some(port) = server.port {
                    print_field("Server port", &port.to_string());
                }
            }

            // -- Agent --
            print_section("Agent");
            print_field("Connected", if resp.agent_connected { "yes" } else { "no" });
            if let Some(ref hostname) = resp.agent_hostname {
                print_field("Hostname", hostname);
            }
            if let Some(ref version) = resp.agent_version {
                print_field("Version", version);
            }
            if let Some(ref os) = resp.agent_os {
                print_field("OS", os);
            }
            if let Some(ms) = resp.last_heartbeat_ms {
                print_field("Last heartbeat", &format_ms_ago(ms));
            }

            // -- Network --
            if let Some(ref speed) = resp.last_link_speed {
                print_section("Network");
                let latency_ms = speed.latency_us as f64 / 1000.0;
                print_field("Latency", &format!("{latency_ms:.1} ms"));
                let bw_mbps = speed.bandwidth_bytes_per_sec as f64 / (1024.0 * 1024.0);
                print_field("Bandwidth", &format!("{bw_mbps:.1} MB/s"));
                if let Some(ref ts) = speed.measured_at {
                    print_field("Measured", &format!("{} ago", format_duration_since(ts)));
                }
            }

            // -- Proxy --
            if resp.proxy_status.is_some() || resp.proxy_player_count.is_some() {
                print_section("Proxy");
                if let Some(ref status) = resp.proxy_status {
                    print_field("Status", status);
                }
                if let Some(count) = resp.proxy_player_count {
                    print_field("Player count", &count.to_string());
                }
            }

            // -- Sync --
            print_section("Sync");
            if let Some(ref sync_time) = resp.last_sync_time {
                print_field("Last sync", sync_time);
            } else {
                print_field("Last sync", "never");
            }
            if let Some(ref sync_error) = resp.sync_error {
                print_field("Sync error", sync_error);
            }

            // -- Tools --
            if !resp.tools.is_empty() {
                print_section("Tools (coordinator)");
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
        Commands::RefreshProxy => {
            let resp = client
                .refresh_proxy(Request::new(RefreshProxyRequest {}))
                .await?
                .into_inner();
            println!("{}: {}", if resp.accepted { "OK" } else { "Failed" }, resp.message);
        }
        Commands::Check { .. } => unreachable!(),
    }

    Ok(())
}

fn print_section(name: &str) {
    println!();
    println!("── {name} {}", "─".repeat(49usize.saturating_sub(name.len() + 4)));
}

fn print_field(label: &str, value: &str) {
    println!("  {:<17} {value}", format!("{label}:"));
}

fn format_duration_since(ts: &prost_types::Timestamp) -> String {
    let now = std::time::SystemTime::now();
    let then = std::time::SystemTime::try_from(*ts).unwrap_or(now);
    let elapsed = now.duration_since(then).unwrap_or_default();
    let total_secs = elapsed.as_secs();

    if total_secs < 60 {
        format!("{total_secs}s")
    } else if total_secs < 3600 {
        let mins = total_secs / 60;
        let secs = total_secs % 60;
        format!("{mins}m {secs}s")
    } else if total_secs < 86400 {
        let hours = total_secs / 3600;
        let mins = (total_secs % 3600) / 60;
        let secs = total_secs % 60;
        format!("{hours}h {mins}m {secs}s")
    } else {
        let days = total_secs / 86400;
        let hours = (total_secs % 86400) / 3600;
        format!("{days}d {hours}h")
    }
}

fn format_ms_ago(ms: u64) -> String {
    if ms < 1000 {
        format!("{ms}ms ago")
    } else {
        let secs = ms / 1000;
        format!("{secs}s ago")
    }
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
