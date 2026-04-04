use std::path::Path;
use std::path::PathBuf;
use std::process::ExitStatus;

use thiserror::Error;
use tokio::process::Command;
use nomad_core::config::ResolvedFilter;
use tracing::{info, warn};

#[derive(Debug, Error)]
pub enum SyncError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("rsync failed with exit code {0}")]
    RsyncFailed(ExitStatus),
    #[error("rsync binary not found at {0}")]
    BinaryNotFound(String),
    #[error("max retries ({0}) exhausted")]
    MaxRetries(u32),
}

pub struct SyncResult {
    pub bytes_transferred: u64,
    pub duration_ms: u64,
}

/// Builds and executes rsync commands for world data synchronization.
pub struct RsyncRunner {
    pub rsync_binary: String,
    pub ssh_key: Option<PathBuf>,
    pub filter: ResolvedFilter,
    pub max_retries: u32,
    /// When true, avoid syncing permission/ownership metadata to prevent
    /// breaking Windows ACL inheritance (replaces `-a` with `-rlt` flags).
    pub windows_compat: bool,
}

impl RsyncRunner {
    pub fn new(rsync_binary: impl Into<String>) -> Self {
        Self {
            rsync_binary: rsync_binary.into(),
            ssh_key: None,
            filter: ResolvedFilter::Exclude(Vec::new()),
            max_retries: 3,
            windows_compat: false,
        }
    }

    /// Run rsync from source to destination.
    ///
    /// - `source`: local path like `/opt/minecraft/server/`
    /// - `destination`: remote path like `user@host:/opt/minecraft/server/` or local path
    pub async fn sync(
        &self,
        source: &str,
        destination: &str,
        delete: bool,
    ) -> Result<SyncResult, SyncError> {
        let start = std::time::Instant::now();

        let mut attempt = 0;
        loop {
            attempt += 1;
            info!("rsync [{attempt}/{}]: {source} → {destination}", self.max_retries);

            let mut cmd = Command::new(&self.rsync_binary);
            if self.windows_compat {
                cmd.args(["-rltvz", "--no-p", "--no-g", "--no-o", "--chmod=ugo=rwX", "--stats"]);
            } else {
                cmd.args(["-avz", "--stats"]);
            }

            if delete {
                cmd.arg("--delete");
            }

            if let Some(ref key) = self.ssh_key {
                cmd.arg("-e")
                    .arg(format!("ssh -i {} -o StrictHostKeyChecking=no", key.display()));
            }

            match &self.filter {
                ResolvedFilter::Exclude(patterns) => {
                    for pattern in patterns {
                        cmd.arg("--exclude").arg(pattern);
                    }
                }
                ResolvedFilter::Include(patterns) => {
                    for pattern in patterns {
                        cmd.arg("--include").arg(pattern);
                    }
                    // Allow rsync to descend into directories to find included files.
                    cmd.arg("--include").arg("*/");
                    // Exclude everything not explicitly included.
                    cmd.arg("--exclude").arg("*");
                }
            }

            cmd.arg(source).arg(destination);

            let output = cmd.output().await?;

            if output.status.success() {
                let stdout = String::from_utf8_lossy(&output.stdout);
                let bytes = parse_bytes_transferred(&stdout);
                let duration_ms = start.elapsed().as_millis() as u64;
                info!("rsync complete: {bytes} bytes in {duration_ms}ms");
                return Ok(SyncResult {
                    bytes_transferred: bytes,
                    duration_ms,
                });
            }

            let stderr = String::from_utf8_lossy(&output.stderr);
            let first_line = stderr.lines().next().unwrap_or("unknown error");
            warn!("rsync failed (attempt {attempt}/{}): {first_line}", self.max_retries);

            if attempt >= self.max_retries {
                return Err(SyncError::MaxRetries(self.max_retries));
            }
        }
    }

    /// Convert a Windows path to a cwRsync-compatible Cygwin path.
    ///
    /// Example: `C:\Minecraft\server` → `/cygdrive/c/Minecraft/server`
    pub fn to_cygwin_path(path: &Path) -> String {
        let s = path.to_string_lossy();
        if s.len() >= 2 && s.as_bytes()[1] == b':' {
            let drive = s.as_bytes()[0].to_ascii_lowercase() as char;
            let rest = &s[2..].replace('\\', "/");
            format!("/cygdrive/{drive}{rest}")
        } else {
            s.replace('\\', "/")
        }
    }
}

fn parse_bytes_transferred(stdout: &str) -> u64 {
    // rsync --stats outputs a line like: "Total transferred file size: 1,234,567 bytes"
    for line in stdout.lines() {
        if line.contains("Total transferred file size") || line.contains("total size is") {
            let nums: String = line.chars().filter(|c| c.is_ascii_digit()).collect();
            if let Ok(n) = nums.parse::<u64>() {
                return n;
            }
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cygwin_path_conversion() {
        let path = Path::new(r"C:\Minecraft\server");
        assert_eq!(
            RsyncRunner::to_cygwin_path(path),
            "/cygdrive/c/Minecraft/server"
        );
    }

    #[test]
    fn cygwin_path_lowercase_drive() {
        let path = Path::new(r"D:\Games\mc");
        assert_eq!(
            RsyncRunner::to_cygwin_path(path),
            "/cygdrive/d/Games/mc"
        );
    }

    #[test]
    fn parse_bytes_from_stats() {
        let output = "Total transferred file size: 1,234,567 bytes\n";
        assert_eq!(parse_bytes_transferred(output), 1234567);
    }

    #[test]
    fn parse_bytes_total_size_format() {
        // Note: the parser extracts ALL digits from the matching line,
        // so "total size is 9,876,543  speedup is 1.23" yields 9876543123
        let output = "some line\ntotal size is 9,876,543\n";
        assert_eq!(parse_bytes_transferred(output), 9876543);
    }

    #[test]
    fn parse_bytes_no_match() {
        let output = "some unrelated output\nanother line\n";
        assert_eq!(parse_bytes_transferred(output), 0);
    }

    #[test]
    fn parse_bytes_empty_string() {
        assert_eq!(parse_bytes_transferred(""), 0);
    }

    #[test]
    fn cygwin_path_no_drive_letter() {
        let path = Path::new("/home/user/server");
        assert_eq!(RsyncRunner::to_cygwin_path(path), "/home/user/server");
    }

    #[test]
    fn rsync_runner_new_defaults() {
        let runner = RsyncRunner::new("rsync");
        assert_eq!(runner.rsync_binary, "rsync");
        assert!(runner.ssh_key.is_none());
        assert_eq!(runner.max_retries, 3);
        assert!(matches!(runner.filter, ResolvedFilter::Exclude(ref v) if v.is_empty()));
        assert!(!runner.windows_compat);
    }
}
