use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Top-level coordinator configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoordinatorConfig {
    pub general: GeneralConfig,
    pub proxy: ProxyConfig,
    pub grpc: GrpcConfig,
    pub minecraft: MinecraftConfig,
    pub agent: AgentConfig,
    pub sync: SyncConfig,
    #[serde(default)]
    pub snapshots: SnapshotConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GeneralConfig {
    pub state_file: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyConfig {
    /// Address of the Velocity plugin's command port.
    pub velocity_command_addr: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GrpcConfig {
    pub agent_listen: String,
    pub control_listen: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MinecraftConfig {
    pub server_dir: PathBuf,
    pub start_command: String,
    pub rcon_port: u16,
    pub rcon_password: String,
    /// Timeout in seconds to wait for `save-all flush` to complete.
    #[serde(default = "default_save_timeout")]
    pub save_timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentConfig {
    pub heartbeat_timeout_secs: u64,
    /// Seconds to warn players before a migration or graceful shutdown begins.
    #[serde(default = "default_migration_warning")]
    pub migration_warning_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncConfig {
    pub rsync_binary: String,
    /// Path to the MC server directory on the remote (agent) machine.
    /// Must be set so rsync knows where to copy world data to/from.
    pub remote_server_dir: PathBuf,
    /// SSH host for rsync (IP, hostname, or user@host).
    /// Leave empty for local same-machine testing (rsync will copy between
    /// local directories without SSH).
    #[serde(default)]
    pub remote_host: String,
    #[serde(default)]
    pub ssh_key: Option<PathBuf>,
    #[serde(default = "default_periodic_sync_interval")]
    pub periodic_sync_interval_secs: u64,
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,
    #[serde(default)]
    pub exclude: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub directory: Option<PathBuf>,
    #[serde(default = "default_retention_count")]
    pub retention_count: u32,
}

impl Default for SnapshotConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            directory: None,
            retention_count: default_retention_count(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LoggingConfig {
    #[serde(default = "default_log_level")]
    pub level: String,
    #[serde(default = "default_log_format")]
    pub format: String,
    #[serde(default)]
    pub seq: Option<SeqConfig>,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: default_log_level(),
            format: default_log_format(),
            seq: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SeqConfig {
    pub endpoint: String,
    #[serde(default)]
    pub api_key: Option<String>,
}

/// Top-level agent configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentNodeConfig {
    pub general: AgentGeneralConfig,
    pub minecraft: MinecraftConfig,
    pub sync: AgentSyncConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentGeneralConfig {
    pub coordinator_address: String,
    /// Total time budget (seconds) for graceful shutdown: save, stop, wait for sync.
    #[serde(default = "default_shutdown_timeout")]
    pub shutdown_timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSyncConfig {
    #[serde(default = "default_rsync_binary")]
    pub rsync_binary: String,
}

fn default_periodic_sync_interval() -> u64 {
    300
}
fn default_max_retries() -> u32 {
    3
}
fn default_retention_count() -> u32 {
    3
}
fn default_log_level() -> String {
    "info".into()
}
fn default_log_format() -> String {
    "pretty".into()
}
fn default_save_timeout() -> u64 {
    60
}
fn default_rsync_binary() -> String {
    "rsync".into()
}
fn default_shutdown_timeout() -> u64 {
    30
}
fn default_migration_warning() -> u64 {
    300
}
