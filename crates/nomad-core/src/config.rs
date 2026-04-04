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
    /// Minecraft game port for SLP readiness checks.
    #[serde(default = "default_server_port")]
    pub server_port: u16,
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

/// Filter mode for sync file filtering.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FilterMode {
    /// Exclude matching patterns (blacklist). Everything else is synced.
    Exclude,
    /// Include only matching patterns (whitelist). Everything else is excluded.
    Include,
}

/// Advanced sync filter configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncFilter {
    pub mode: FilterMode,
    #[serde(default)]
    pub patterns: Vec<String>,
}

/// Resolved filter ready to be applied to rsync commands.
#[derive(Debug, Clone)]
pub enum ResolvedFilter {
    /// Exclude these patterns; sync everything else.
    Exclude(Vec<String>),
    /// Include only these patterns; exclude everything else.
    Include(Vec<String>),
}

/// Returns the default set of server-specific files that should not be synced.
pub fn default_server_excludes() -> Vec<String> {
    [
        "server.properties",
        "eula.txt",
        "session.lock",
        "*.log",
        "logs/",
        "crash-reports/",
    ]
    .iter()
    .map(|s| String::from(*s))
    .collect()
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
    /// Legacy exclude patterns. Merged with defaults in exclude mode.
    #[serde(default)]
    pub exclude: Vec<String>,
    /// Advanced filter configuration. Overrides the default exclude/include behavior.
    #[serde(default)]
    pub filter: Option<SyncFilter>,
    /// Set to true to disable the built-in default excludes (server.properties, etc.).
    #[serde(default)]
    pub no_default_excludes: bool,
}

impl SyncConfig {
    /// Resolve the final filter to apply to rsync, combining defaults, legacy
    /// excludes, and advanced filter config.
    pub fn resolve_filter(&self) -> ResolvedFilter {
        // Include (whitelist) mode: only sync the specified patterns.
        if let Some(SyncFilter { mode: FilterMode::Include, patterns }) = &self.filter {
            return ResolvedFilter::Include(patterns.clone());
        }

        // Exclude (blacklist) mode: merge defaults + legacy + advanced patterns.
        let mut excludes = Vec::new();

        if !self.no_default_excludes {
            excludes.extend(default_server_excludes());
        }

        excludes.extend(self.exclude.clone());

        if let Some(SyncFilter { mode: FilterMode::Exclude, patterns }) = &self.filter {
            excludes.extend(patterns.clone());
        }

        // Deduplicate while preserving order.
        let mut seen = std::collections::HashSet::new();
        excludes.retain(|p| seen.insert(p.clone()));

        ResolvedFilter::Exclude(excludes)
    }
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
fn default_server_port() -> u16 {
    25565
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

#[cfg(test)]
mod tests {
    use super::*;

    fn make_sync_config(
        exclude: Vec<&str>,
        filter: Option<SyncFilter>,
        no_default_excludes: bool,
    ) -> SyncConfig {
        SyncConfig {
            rsync_binary: "rsync".into(),
            remote_server_dir: "/tmp".into(),
            remote_host: String::new(),
            ssh_key: None,
            periodic_sync_interval_secs: 300,
            max_retries: 3,
            exclude: exclude.into_iter().map(String::from).collect(),
            filter,
            no_default_excludes,
        }
    }

    #[test]
    fn resolve_filter_defaults() {
        let cfg = make_sync_config(vec![], None, false);
        match cfg.resolve_filter() {
            ResolvedFilter::Exclude(patterns) => {
                assert!(patterns.contains(&"server.properties".into()));
                assert!(patterns.contains(&"session.lock".into()));
                assert!(patterns.contains(&"eula.txt".into()));
                assert!(!patterns.contains(&"ops.json".into()));
                assert_eq!(patterns.len(), default_server_excludes().len());
            }
            ResolvedFilter::Include(_) => panic!("expected Exclude"),
        }
    }

    #[test]
    fn resolve_filter_legacy_merge() {
        let cfg = make_sync_config(vec!["my-file.txt"], None, false);
        match cfg.resolve_filter() {
            ResolvedFilter::Exclude(patterns) => {
                assert!(patterns.contains(&"server.properties".into()));
                assert!(patterns.contains(&"my-file.txt".into()));
            }
            ResolvedFilter::Include(_) => panic!("expected Exclude"),
        }
    }

    #[test]
    fn resolve_filter_no_defaults() {
        let cfg = make_sync_config(vec!["only-this.txt"], None, true);
        match cfg.resolve_filter() {
            ResolvedFilter::Exclude(patterns) => {
                assert!(!patterns.contains(&"server.properties".into()));
                assert_eq!(patterns, vec!["only-this.txt"]);
            }
            ResolvedFilter::Include(_) => panic!("expected Exclude"),
        }
    }

    #[test]
    fn resolve_filter_include_mode() {
        let filter = SyncFilter {
            mode: FilterMode::Include,
            patterns: vec!["world/".into(), "plugins/".into()],
        };
        let cfg = make_sync_config(vec![], Some(filter), false);
        match cfg.resolve_filter() {
            ResolvedFilter::Include(patterns) => {
                assert_eq!(patterns, vec!["world/", "plugins/"]);
            }
            ResolvedFilter::Exclude(_) => panic!("expected Include"),
        }
    }

    #[test]
    fn resolve_filter_dedup() {
        // "*.log" is in defaults and also in legacy — should appear only once.
        let cfg = make_sync_config(vec!["*.log", "extra.txt"], None, false);
        match cfg.resolve_filter() {
            ResolvedFilter::Exclude(patterns) => {
                let log_count = patterns.iter().filter(|p| *p == "*.log").count();
                assert_eq!(log_count, 1);
                assert!(patterns.contains(&"extra.txt".into()));
            }
            ResolvedFilter::Include(_) => panic!("expected Exclude"),
        }
    }

    #[test]
    fn default_values() {
        assert_eq!(super::default_periodic_sync_interval(), 300);
        assert_eq!(super::default_max_retries(), 3);
        assert_eq!(super::default_retention_count(), 3);
        assert_eq!(super::default_log_level(), "info");
        assert_eq!(super::default_log_format(), "pretty");
        assert_eq!(super::default_server_port(), 25565);
        assert_eq!(super::default_save_timeout(), 60);
        assert_eq!(super::default_rsync_binary(), "rsync");
        assert_eq!(super::default_shutdown_timeout(), 30);
        assert_eq!(super::default_migration_warning(), 300);
    }

    #[test]
    fn snapshot_config_default() {
        let cfg = SnapshotConfig::default();
        assert!(!cfg.enabled);
        assert!(cfg.directory.is_none());
        assert_eq!(cfg.retention_count, 3);
    }

    #[test]
    fn logging_config_default() {
        let cfg = LoggingConfig::default();
        assert_eq!(cfg.level, "info");
        assert_eq!(cfg.format, "pretty");
        assert!(cfg.seq.is_none());
    }

    #[test]
    fn default_server_excludes_content() {
        let excludes = super::default_server_excludes();
        assert!(excludes.contains(&"server.properties".to_string()));
        assert!(excludes.contains(&"eula.txt".to_string()));
        assert!(excludes.contains(&"session.lock".to_string()));
        assert!(excludes.contains(&"*.log".to_string()));
        assert!(excludes.contains(&"logs/".to_string()));
        assert!(excludes.contains(&"crash-reports/".to_string()));
        assert_eq!(excludes.len(), 6);
    }

    #[test]
    fn resolve_filter_advanced_exclude_merge() {
        let filter = SyncFilter {
            mode: FilterMode::Exclude,
            patterns: vec!["advanced-extra.yml".into()],
        };
        let cfg = make_sync_config(vec!["legacy.txt"], Some(filter), false);
        match cfg.resolve_filter() {
            ResolvedFilter::Exclude(patterns) => {
                assert!(patterns.contains(&"server.properties".into()));
                assert!(patterns.contains(&"legacy.txt".into()));
                assert!(patterns.contains(&"advanced-extra.yml".into()));
            }
            ResolvedFilter::Include(_) => panic!("expected Exclude"),
        }
    }
}
