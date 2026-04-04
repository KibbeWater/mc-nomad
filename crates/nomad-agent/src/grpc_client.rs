use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio_stream::StreamExt;
use tonic::{Request, Streaming};
use tracing::{error, info, warn};

use nomad_core::config::AgentNodeConfig;
use nomad_proto::nomad::v1::agent_service_client::AgentServiceClient;
use nomad_proto::nomad::v1::*;

use crate::executor::Executor;

pub async fn run_agent_loop(
    coordinator_addr: &str,
    config: &AgentNodeConfig,
    shutdown_rx: oneshot::Receiver<()>,
) -> Result<()> {
    info!(addr = coordinator_addr, "Connecting to coordinator");

    let mut client = AgentServiceClient::connect(coordinator_addr.to_string()).await?;

    let executor = Arc::new(Mutex::new(Executor::new(config)));
    let (tx, rx) = mpsc::channel::<AgentMessage>(32);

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

    // Start heartbeat task (with a cancel handle so we can stop it during shutdown)
    let heartbeat_cancel = tokio_util::sync::CancellationToken::new();
    let heartbeat_tx = tx.clone();
    let heartbeat_executor = executor.clone();
    let heartbeat_token = heartbeat_cancel.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(3));
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                _ = heartbeat_token.cancelled() => break,
            }

            let server_info = {
                let mut ex = heartbeat_executor.lock().await;
                let running = ex.is_running();
                let status = if running {
                    McServerStatus::Running
                } else {
                    McServerStatus::Stopped
                };
                let pid = ex.pid().map(|p| p as i32);
                let port = if running { Some(ex.server_port() as u32) } else { None };
                Some(ServerInfo {
                    status: status.into(),
                    player_count: None,
                    max_players: None,
                    pid,
                    port,
                })
            };

            let hb = AgentMessage {
                payload: Some(agent_message::Payload::Heartbeat(Heartbeat {
                    timestamp: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
                    server_info,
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

    // Main loop: process commands OR handle shutdown signal
    tokio::select! {
        _ = process_commands(&mut inbound, &executor, &tx) => {
            warn!("Connection to coordinator lost");
        }
        _ = shutdown_rx => {
            info!("Shutdown signal received, starting graceful shutdown...");
            heartbeat_cancel.cancel();
            graceful_shutdown(
                &mut inbound,
                &executor,
                &tx,
                config.general.shutdown_timeout_secs,
            ).await;
        }
    }

    Ok(())
}

/// Normal command processing loop — returns when the inbound stream ends.
async fn process_commands(
    inbound: &mut Streaming<CoordinatorMessage>,
    executor: &Arc<Mutex<Executor>>,
    tx: &mpsc::Sender<AgentMessage>,
) {
    while let Some(msg) = inbound.next().await {
        match msg {
            Ok(cmd) => {
                handle_command(cmd, executor, tx).await;
            }
            Err(e) => {
                warn!(error = %e, "Error receiving from coordinator");
                break;
            }
        }
    }
}

/// Graceful shutdown: stop MC server, notify coordinator, wait for sync ack.
async fn graceful_shutdown(
    inbound: &mut Streaming<CoordinatorMessage>,
    executor: &Arc<Mutex<Executor>>,
    tx: &mpsc::Sender<AgentMessage>,
    timeout_secs: u64,
) {
    let deadline = Duration::from_secs(timeout_secs);
    let started = tokio::time::Instant::now();

    // 1. Notify coordinator we're shutting down
    let remaining_ms = deadline.as_millis() as u64;
    let shutting_down = AgentMessage {
        payload: Some(agent_message::Payload::ShuttingDown(ShuttingDown {
            reason: "OS shutdown signal".to_string(),
            time_remaining_ms: remaining_ms,
        })),
    };
    let _ = tx.send(shutting_down).await;
    info!(time_budget_secs = timeout_secs, "Sent ShuttingDown to coordinator");

    // 2. Stop MC server if running (save + graceful stop)
    let server_was_running;
    {
        let mut ex = executor.lock().await;
        server_was_running = ex.is_running();
        if server_was_running {
            let stop_budget_ms = deadline
                .saturating_sub(started.elapsed())
                .as_millis() as u64;
            // Reserve 5s for sync wait after stop
            let stop_timeout = stop_budget_ms.saturating_sub(5000).max(5000);

            info!(timeout_ms = stop_timeout, "Stopping MC server (save + stop)...");
            match ex.stop_server(true, stop_timeout).await {
                Ok(result) => {
                    info!(
                        exit_code = result.exit_code,
                        graceful = result.was_graceful,
                        "MC server stopped"
                    );

                    // 3. Tell coordinator the server is stopped
                    let stopped = AgentMessage {
                        payload: Some(agent_message::Payload::ServerStopped(ServerStopped {
                            exit_code: result.exit_code,
                            was_graceful: result.was_graceful,
                        })),
                    };
                    let _ = tx.send(stopped).await;
                }
                Err(e) => {
                    error!(error = %e, "Failed to stop MC server during shutdown");
                    let stopped = AgentMessage {
                        payload: Some(agent_message::Payload::ServerStopped(ServerStopped {
                            exit_code: -1,
                            was_graceful: false,
                        })),
                    };
                    let _ = tx.send(stopped).await;
                }
            }
        } else {
            info!("MC server not running, nothing to stop");
        }
    }

    // 4. Wait for ShutdownAck from coordinator (coordinator syncs data then acks)
    let remaining = deadline.saturating_sub(started.elapsed());
    if !remaining.is_zero() {
        info!(
            remaining_secs = remaining.as_secs(),
            "Waiting for coordinator ShutdownAck..."
        );
        let ack_timeout = tokio::time::sleep(remaining);
        tokio::pin!(ack_timeout);

        loop {
            tokio::select! {
                msg = inbound.next() => {
                    match msg {
                        Some(Ok(cmd)) => {
                            if matches!(
                                cmd.payload,
                                Some(coordinator_message::Payload::ShutdownAck(_))
                            ) {
                                info!("Received ShutdownAck from coordinator — sync complete");
                                break;
                            }
                            // Ignore other commands during shutdown
                        }
                        _ => {
                            info!("Coordinator stream ended during shutdown");
                            break;
                        }
                    }
                }
                _ = &mut ack_timeout => {
                    warn!("Timed out waiting for ShutdownAck from coordinator");
                    break;
                }
            }
        }
    } else {
        warn!("No time remaining for ShutdownAck — exiting immediately");
    }

    info!("Graceful shutdown sequence complete");
}

async fn handle_command(
    cmd: CoordinatorMessage,
    executor: &Arc<Mutex<Executor>>,
    tx: &mpsc::Sender<AgentMessage>,
) {
    match cmd.payload {
        Some(coordinator_message::Payload::StartServer(_start)) => {
            info!("Received START_SERVER command");
            let exec = executor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut ex = exec.lock().await;
                match ex.start_server().await {
                    Ok(result) => {
                        let msg = AgentMessage {
                            payload: Some(agent_message::Payload::ServerReady(ServerReady {
                                port: result.port as u32,
                                pid: result.pid as i32,
                            })),
                        };
                        let _ = tx.send(msg).await;
                    }
                    Err(e) => {
                        error!(error = %e, "Failed to start server");
                        let msg = AgentMessage {
                            payload: Some(agent_message::Payload::ServerStopped(ServerStopped {
                                exit_code: -1,
                                was_graceful: false,
                            })),
                        };
                        let _ = tx.send(msg).await;
                    }
                }
            });
        }
        Some(coordinator_message::Payload::StopServer(stop)) => {
            info!(save_first = stop.save_first, timeout_ms = stop.timeout_ms, "Received STOP_SERVER command");
            let exec = executor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let mut ex = exec.lock().await;
                match ex.stop_server(stop.save_first, stop.timeout_ms).await {
                    Ok(result) => {
                        let msg = AgentMessage {
                            payload: Some(agent_message::Payload::ServerStopped(ServerStopped {
                                exit_code: result.exit_code,
                                was_graceful: result.was_graceful,
                            })),
                        };
                        let _ = tx.send(msg).await;
                    }
                    Err(e) => {
                        error!(error = %e, "Failed to stop server");
                        let msg = AgentMessage {
                            payload: Some(agent_message::Payload::ServerStopped(ServerStopped {
                                exit_code: -1,
                                was_graceful: false,
                            })),
                        };
                        let _ = tx.send(msg).await;
                    }
                }
            });
        }
        Some(coordinator_message::Payload::RunSync(sync)) => {
            info!(source = %sync.source_path, dest_host = %sync.destination_host, "Received RUN_SYNC command");
            let exec = executor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let ex = exec.lock().await;
                let result = ex
                    .run_sync(&sync.source_path, &sync.destination_host, &sync.destination_path)
                    .await;

                let sync_result = match result {
                    Ok(r) => r,
                    Err(e) => {
                        error!(error = %e, "Sync failed");
                        crate::executor::SyncResult {
                            bytes_transferred: 0,
                            duration_ms: 0,
                            success: false,
                            error_message: Some(e.to_string()),
                        }
                    }
                };

                let msg = AgentMessage {
                    payload: Some(agent_message::Payload::SyncComplete(
                        nomad_proto::nomad::v1::SyncComplete {
                            result: Some(nomad_proto::nomad::v1::SyncResult {
                                success: sync_result.success,
                                bytes_transferred: sync_result.bytes_transferred,
                                duration_ms: sync_result.duration_ms,
                                error_message: sync_result.error_message,
                            }),
                        },
                    )),
                };
                let _ = tx.send(msg).await;
            });
        }
        Some(coordinator_message::Payload::Ping(_)) => {
            tracing::trace!("Received PING");
        }
        Some(coordinator_message::Payload::MeasureLinkSpeed(speed)) => {
            info!(target = %speed.target_host, port = speed.target_port, "Received MEASURE_LINK_SPEED command");
            let exec = executor.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let ex = exec.lock().await;
                match ex
                    .measure_speed(
                        &speed.target_host,
                        speed.target_port as u16,
                        speed.test_size_bytes,
                    )
                    .await
                {
                    Ok(result) => {
                        let msg = AgentMessage {
                            payload: Some(agent_message::Payload::LinkSpeedReport(
                                LinkSpeedReport {
                                    result: Some(LinkSpeedResult {
                                        bandwidth_bytes_per_sec: result.bandwidth_bps,
                                        latency_us: result.latency_us,
                                        measured_at: Some(prost_types::Timestamp::from(
                                            std::time::SystemTime::now(),
                                        )),
                                    }),
                                },
                            )),
                        };
                        let _ = tx.send(msg).await;
                    }
                    Err(e) => {
                        warn!(error = %e, "Link speed measurement failed");
                    }
                }
            });
        }
        Some(coordinator_message::Payload::ConsoleCommand(cmd)) => {
            info!(command = %cmd.command, "Received CONSOLE_COMMAND");
            let mut ex = executor.lock().await;
            if let Err(e) = ex.send_command(&cmd.command).await {
                warn!(error = %e, "Failed to send console command to MC server");
            }
        }
        Some(coordinator_message::Payload::ShutdownAck(_)) => {
            // Handled in graceful_shutdown loop, ignore here during normal operation
        }
        None => {}
    }
}

fn gethostname() -> String {
    hostname::get()
        .map(|h| h.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "unknown".to_string())
}
