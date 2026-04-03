use anyhow::Result;
use clap::{Parser, Subcommand};
use tonic::Request;

use nomad_proto::nomad::v1::control_service_client::ControlServiceClient;
use nomad_proto::nomad::v1::*;

#[derive(Parser)]
#[command(name = "nomad-cli", about = "mc-nomad command-line interface")]
struct Cli {
    /// Coordinator control address
    #[arg(short, long, default_value = "http://127.0.0.1:9801")]
    addr: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Show current system status
    Status,
    /// Force a migration to a target node
    Migrate {
        /// Target: "homelab" or "pc"
        target: String,
    },
    /// Force a sync operation
    Sync,
    /// Show recent events
    Events {
        /// Number of events to show
        #[arg(short, long, default_value = "20")]
        limit: u32,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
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
                .force_migrate(Request::new(ForceMigrateRequest {
                    target: target_enum.into(),
                }))
                .await?
                .into_inner();

            println!(
                "{}: {}",
                if resp.accepted { "Accepted" } else { "Rejected" },
                resp.message
            );
        }
        Commands::Sync => {
            let resp = client
                .force_sync(Request::new(ForceSyncRequest {}))
                .await?
                .into_inner();

            println!(
                "{}: {}",
                if resp.accepted { "Accepted" } else { "Rejected" },
                resp.message
            );
        }
        Commands::Events { limit } => {
            let resp = client
                .get_events(Request::new(GetEventsRequest { limit }))
                .await?
                .into_inner();

            if resp.events.is_empty() {
                println!("No events.");
            } else {
                for event in resp.events {
                    println!("[{}] {}: {}", event.event_type, event.id, event.message);
                }
            }
        }
    }

    Ok(())
}
