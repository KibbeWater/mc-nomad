use std::path::Path;

use chrono::{DateTime, Utc};
use nomad_core::state::SystemState;
use tracing::{info, warn};

/// Load persisted state from disk, falling back to HomelabActive.
pub async fn load_state(path: &Path) -> (SystemState, Option<DateTime<Utc>>) {
    match tokio::fs::read_to_string(path).await {
        Ok(contents) => match serde_json::from_str::<PersistedState>(&contents) {
            Ok(persisted) => {
                let state = persisted.state;
                let sync_time = persisted
                    .last_successful_sync
                    .and_then(|s| s.parse::<DateTime<Utc>>().ok());

                // Recover from stale migration states
                let state = match state {
                    SystemState::MigratingToPc | SystemState::MigratingToHomelab => {
                        warn!(
                            persisted = %state,
                            "Coordinator restarted during migration — recovering to HomelabActive"
                        );
                        SystemState::HomelabActive
                    }
                    other => {
                        info!(state = %other, "Restored persisted state");
                        other
                    }
                };

                (state, sync_time)
            }
            Err(e) => {
                warn!(error = %e, "Failed to parse persisted state, using default");
                (SystemState::default(), None)
            }
        },
        Err(_) => {
            info!("No persisted state found, starting as HomelabActive");
            (SystemState::default(), None)
        }
    }
}

/// Save current state and sync info to disk.
pub async fn save_state(
    path: &Path,
    state: SystemState,
    last_sync: Option<DateTime<Utc>>,
) -> std::io::Result<()> {
    let persisted = PersistedState {
        state,
        updated_at: Utc::now().to_rfc3339(),
        last_successful_sync: last_sync.map(|t| t.to_rfc3339()),
    };
    let json = serde_json::to_string_pretty(&persisted)?;

    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    tokio::fs::write(path, json).await?;
    info!(%state, "State persisted to disk");
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize)]
struct PersistedState {
    state: SystemState,
    updated_at: String,
    #[serde(default)]
    last_successful_sync: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    #[tokio::test]
    async fn save_and_load_roundtrip_homelab_active() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");

        save_state(&path, SystemState::HomelabActive, None).await.unwrap();
        let (state, sync_time) = load_state(&path).await;
        assert_eq!(state, SystemState::HomelabActive);
        assert!(sync_time.is_none());
    }

    #[tokio::test]
    async fn save_and_load_roundtrip_pc_active() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");

        let sync = Some(Utc::now());
        save_state(&path, SystemState::PcActive, sync).await.unwrap();
        let (state, sync_time) = load_state(&path).await;
        assert_eq!(state, SystemState::PcActive);
        assert!(sync_time.is_some());
    }

    #[tokio::test]
    async fn save_and_load_roundtrip_unstable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");

        save_state(&path, SystemState::Unstable, None).await.unwrap();
        let (state, _) = load_state(&path).await;
        assert_eq!(state, SystemState::Unstable);
    }

    #[tokio::test]
    async fn load_migrating_to_pc_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");

        save_state(&path, SystemState::MigratingToPc, None).await.unwrap();
        let (state, _) = load_state(&path).await;
        assert_eq!(state, SystemState::HomelabActive);
    }

    #[tokio::test]
    async fn load_migrating_to_homelab_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");

        save_state(&path, SystemState::MigratingToHomelab, None).await.unwrap();
        let (state, _) = load_state(&path).await;
        assert_eq!(state, SystemState::HomelabActive);
    }

    #[tokio::test]
    async fn load_missing_file_returns_default() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nope.json");

        let (state, sync_time) = load_state(&path).await;
        assert_eq!(state, SystemState::HomelabActive);
        assert!(sync_time.is_none());
    }

    #[tokio::test]
    async fn load_corrupt_json_returns_default() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");

        tokio::fs::write(&path, "{{not valid json").await.unwrap();
        let (state, sync_time) = load_state(&path).await;
        assert_eq!(state, SystemState::HomelabActive);
        assert!(sync_time.is_none());
    }

    #[tokio::test]
    async fn save_creates_parent_directories() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a").join("b").join("state.json");

        save_state(&path, SystemState::PcActive, None).await.unwrap();
        let (state, _) = load_state(&path).await;
        assert_eq!(state, SystemState::PcActive);
    }
}
