use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result};
use tracing::{info, warn};

use nomad_core::config::AgentNodeConfig;
use nomad_process::health::check_server_ready;
use nomad_process::manager::McProcessManager;
use nomad_rcon::RconClient;
use nomad_sync::rsync::RsyncRunner;
use nomad_sync::speed;

/// The executor runs commands received from the coordinator.
pub struct Executor {
    process_manager: McProcessManager,
    rsync_runner: RsyncRunner,
    rcon_addr: SocketAddr,
    rcon_password: String,
    save_timeout_secs: u64,
    mc_port: u16,
}

pub struct StartResult {
    pub pid: u32,
    pub port: u16,
}

pub struct StopResult {
    pub exit_code: i32,
    pub was_graceful: bool,
}

pub struct SyncResult {
    pub bytes_transferred: u64,
    pub duration_ms: u64,
    pub success: bool,
    pub error_message: Option<String>,
}

pub struct PermissionResult {
    pub success: bool,
    pub files_checked: u32,
    pub failures_count: u32,
    pub failed_paths: Vec<String>,
    pub error_message: Option<String>,
}

pub struct SpeedResult {
    pub bandwidth_bps: u64,
    pub latency_us: u64,
}

impl Executor {
    pub fn new(config: &AgentNodeConfig) -> Self {
        let rcon_addr = SocketAddr::from(([127, 0, 0, 1], config.minecraft.rcon_port));

        Self {
            process_manager: McProcessManager::new(
                config.minecraft.server_dir.clone(),
                config.minecraft.start_command.clone(),
            ),
            rsync_runner: {
                let mut r = RsyncRunner::new(&config.sync.rsync_binary);
                r.windows_compat = cfg!(windows);
                r
            },
            rcon_addr,
            rcon_password: config.minecraft.rcon_password.clone(),
            save_timeout_secs: config.minecraft.save_timeout_secs,
            mc_port: config.minecraft.server_port,
        }
    }

    /// Start the Minecraft server and wait for it to be ready.
    pub async fn start_server(&mut self) -> Result<StartResult> {
        let pid = self.process_manager.start().await?;
        info!(pid, "MC server process started, waiting for readiness...");

        let mc_addr = SocketAddr::from(([127, 0, 0, 1], self.mc_port));

        // Poll for server readiness with SLP
        let mut attempts = 0;
        let max_attempts = 120; // 2 minutes at 1s intervals
        loop {
            attempts += 1;
            if check_server_ready(mc_addr, Duration::from_secs(2)).await {
                info!(pid, attempts, "MC server is ready");
                return Ok(StartResult {
                    pid,
                    port: self.mc_port,
                });
            }

            if attempts >= max_attempts {
                warn!("MC server readiness check timed out");
                return Ok(StartResult {
                    pid,
                    port: self.mc_port,
                });
            }

            // Check if process has exited
            if !self.process_manager.is_running() {
                anyhow::bail!("MC server process exited before becoming ready");
            }

            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Stop the Minecraft server, optionally saving first via RCON.
    pub async fn stop_server(&mut self, save_first: bool, timeout_ms: u64) -> Result<StopResult> {
        if save_first {
            match RconClient::connect(self.rcon_addr, &self.rcon_password).await {
                Ok(mut rcon) => {
                    info!("Sending save-all flush via RCON");
                    let save_timeout = Duration::from_secs(self.save_timeout_secs);
                    match rcon.save_all_and_wait(save_timeout).await {
                        Ok(resp) => info!(%resp, "Save completed"),
                        Err(e) => warn!(error = %e, "Save may not have completed fully"),
                    }
                    info!("Sending stop via RCON");
                    let _ = rcon.command("stop").await;
                }
                Err(e) => {
                    warn!(error = %e, "RCON connection failed, falling back to stdin commands");
                    if self.process_manager.is_running() {
                        info!("Sending save-all via stdin");
                        let _ = self.process_manager.send_command("save-all").await;
                        tokio::time::sleep(Duration::from_secs(5)).await;
                        info!("Sending stop via stdin");
                        let _ = self.process_manager.send_command("stop").await;
                    }
                }
            }
        }

        let timeout = Duration::from_millis(timeout_ms.max(5000));
        let exit_code = self.process_manager.stop(timeout).await?;

        Ok(StopResult {
            exit_code,
            was_graceful: save_first,
        })
    }

    /// Run rsync synchronization.
    pub async fn run_sync(
        &self,
        source: &str,
        destination_host: &str,
        destination_path: &str,
    ) -> Result<SyncResult> {
        let destination = format!("{destination_host}:{destination_path}");

        match self.rsync_runner.sync(source, &destination, true).await {
            Ok(result) => Ok(SyncResult {
                bytes_transferred: result.bytes_transferred,
                duration_ms: result.duration_ms,
                success: true,
                error_message: None,
            }),
            Err(e) => Ok(SyncResult {
                bytes_transferred: 0,
                duration_ms: 0,
                success: false,
                error_message: Some(e.to_string()),
            }),
        }
    }

    /// Measure link speed to a target.
    pub async fn measure_speed(&self, target_host: &str, target_port: u16, test_size: u64) -> Result<SpeedResult> {
        let addr: SocketAddr = format!("{target_host}:{target_port}")
            .parse()
            .context("Invalid speed test target address")?;

        let result = speed::measure_link_speed(addr, test_size as usize).await?;

        Ok(SpeedResult {
            bandwidth_bps: result.bandwidth_bps,
            latency_us: result.latency_us,
        })
    }

    /// Validate that all files in a directory have read/write permissions.
    pub async fn validate_permissions(&self, directory: &str) -> Result<PermissionResult> {
        let path = std::path::Path::new(directory);
        match nomad_sync::validate::validate_permissions(path).await {
            Ok(result) => {
                let success = result.failures.is_empty();
                Ok(PermissionResult {
                    success,
                    files_checked: result.files_checked,
                    failures_count: result.failures.len() as u32,
                    failed_paths: result.failures.into_iter().take(50).collect(),
                    error_message: None,
                })
            }
            Err(e) => Ok(PermissionResult {
                success: false,
                files_checked: 0,
                failures_count: 0,
                failed_paths: vec![],
                error_message: Some(e.to_string()),
            }),
        }
    }

    pub fn is_running(&mut self) -> bool {
        self.process_manager.is_running()
    }

    pub fn pid(&self) -> Option<u32> {
        self.process_manager.pid()
    }

    pub fn server_port(&self) -> u16 {
        self.mc_port
    }

    /// Send a command line to the running MC server's stdin.
    pub async fn send_command(&mut self, command: &str) -> Result<()> {
        self.process_manager
            .send_command(command)
            .await
            .map_err(|e| anyhow::anyhow!("send_command failed: {e}"))
    }
}
