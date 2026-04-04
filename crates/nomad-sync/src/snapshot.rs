use std::path::{Path, PathBuf};

use thiserror::Error;
use tracing::{info, instrument};

#[derive(Debug, Error)]
pub enum SnapshotError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("tar/compression failed: {0}")]
    Compression(String),
}

/// Manages rolling compressed snapshots of the server directory.
pub struct SnapshotManager {
    pub snapshot_dir: PathBuf,
    pub retention_count: u32,
}

impl SnapshotManager {
    pub fn new(snapshot_dir: impl Into<PathBuf>, retention_count: u32) -> Self {
        Self {
            snapshot_dir: snapshot_dir.into(),
            retention_count,
        }
    }

    /// Create a compressed snapshot of the given source directory.
    #[instrument(skip(self))]
    pub async fn create_snapshot(&self, source: &Path) -> Result<PathBuf, SnapshotError> {
        tokio::fs::create_dir_all(&self.snapshot_dir).await?;

        let timestamp = chrono::Utc::now().format("%Y%m%d_%H%M%S");
        let filename = format!("snapshot_{timestamp}.tar.gz");
        let dest = self.snapshot_dir.join(&filename);

        let output = tokio::process::Command::new("tar")
            .arg("-czf")
            .arg(&dest)
            .arg("-C")
            .arg(source.parent().unwrap_or(source))
            .arg(source.file_name().unwrap_or_default())
            .output()
            .await?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(SnapshotError::Compression(stderr.into_owned()));
        }

        info!(?dest, "Snapshot created");
        self.prune().await?;
        Ok(dest)
    }

    /// Remove old snapshots beyond the retention count.
    async fn prune(&self) -> Result<(), SnapshotError> {
        let mut entries: Vec<PathBuf> = Vec::new();
        let mut dir = tokio::fs::read_dir(&self.snapshot_dir).await?;

        while let Some(entry) = dir.next_entry().await? {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) == Some("gz") {
                entries.push(path);
            }
        }

        entries.sort();

        if entries.len() > self.retention_count as usize {
            let to_remove = entries.len() - self.retention_count as usize;
            for path in entries.into_iter().take(to_remove) {
                info!(?path, "Pruning old snapshot");
                tokio::fs::remove_file(path).await?;
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_manager_new() {
        let mgr = SnapshotManager::new("/tmp/snapshots", 5);
        assert_eq!(mgr.snapshot_dir, PathBuf::from("/tmp/snapshots"));
        assert_eq!(mgr.retention_count, 5);
    }
}
