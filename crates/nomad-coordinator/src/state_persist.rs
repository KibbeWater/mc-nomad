use std::path::Path;

use nomad_core::state::SystemState;
use tracing::{info, warn};

/// Load persisted state from disk, falling back to HomelabActive.
pub async fn load_state(path: &Path) -> SystemState {
    match tokio::fs::read_to_string(path).await {
        Ok(contents) => match serde_json::from_str::<PersistedState>(&contents) {
            Ok(persisted) => {
                info!(state = %persisted.state, "Restored persisted state");
                persisted.state
            }
            Err(e) => {
                warn!(error = %e, "Failed to parse persisted state, using default");
                SystemState::default()
            }
        },
        Err(_) => {
            info!("No persisted state found, starting as HomelabActive");
            SystemState::default()
        }
    }
}

/// Save current state to disk.
pub async fn save_state(path: &Path, state: SystemState) -> std::io::Result<()> {
    let persisted = PersistedState {
        state,
        updated_at: chrono::Utc::now().to_rfc3339(),
    };
    let json = serde_json::to_string_pretty(&persisted)?;

    // Ensure parent directory exists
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
}
