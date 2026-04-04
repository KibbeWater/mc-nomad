use nomad_core::state::SystemState;
use tempfile::TempDir;

// The state_persist module is not public, so we test via the JSON format directly.
// The persisted state format is:
// { "state": "...", "updated_at": "...", "last_successful_sync": "..." }

#[derive(serde::Serialize, serde::Deserialize)]
struct PersistedState {
    state: SystemState,
    updated_at: String,
    #[serde(default)]
    last_successful_sync: Option<String>,
}

async fn save_state(path: &std::path::Path, state: SystemState, last_sync: Option<&str>) {
    let persisted = PersistedState {
        state,
        updated_at: chrono::Utc::now().to_rfc3339(),
        last_successful_sync: last_sync.map(String::from),
    };
    let json = serde_json::to_string_pretty(&persisted).unwrap();
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent).await.unwrap();
    }
    tokio::fs::write(path, json).await.unwrap();
}

async fn load_state(path: &std::path::Path) -> (SystemState, Option<String>) {
    match tokio::fs::read_to_string(path).await {
        Ok(contents) => match serde_json::from_str::<PersistedState>(&contents) {
            Ok(persisted) => {
                let state = match persisted.state {
                    SystemState::MigratingToPc | SystemState::MigratingToHomelab => {
                        SystemState::HomelabActive
                    }
                    other => other,
                };
                (state, persisted.last_successful_sync)
            }
            Err(_) => (SystemState::default(), None),
        },
        Err(_) => (SystemState::default(), None),
    }
}

#[tokio::test]
async fn save_and_load_homelab_active() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.json");

    save_state(&path, SystemState::HomelabActive, None).await;
    let (state, sync) = load_state(&path).await;
    assert_eq!(state, SystemState::HomelabActive);
    assert!(sync.is_none());
}

#[tokio::test]
async fn save_and_load_pc_active() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.json");

    save_state(&path, SystemState::PcActive, Some("2024-01-01T00:00:00Z")).await;
    let (state, sync) = load_state(&path).await;
    assert_eq!(state, SystemState::PcActive);
    assert_eq!(sync.as_deref(), Some("2024-01-01T00:00:00Z"));
}

#[tokio::test]
async fn save_and_load_unstable() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.json");

    save_state(&path, SystemState::Unstable, None).await;
    let (state, _) = load_state(&path).await;
    assert_eq!(state, SystemState::Unstable);
}

#[tokio::test]
async fn load_migrating_recovers_to_homelab() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.json");

    // Save a migrating state (as if coordinator crashed mid-migration)
    save_state(&path, SystemState::MigratingToPc, None).await;
    let (state, _) = load_state(&path).await;
    assert_eq!(state, SystemState::HomelabActive);

    save_state(&path, SystemState::MigratingToHomelab, None).await;
    let (state, _) = load_state(&path).await;
    assert_eq!(state, SystemState::HomelabActive);
}

#[tokio::test]
async fn load_missing_file() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("nonexistent.json");

    let (state, sync) = load_state(&path).await;
    assert_eq!(state, SystemState::HomelabActive);
    assert!(sync.is_none());
}

#[tokio::test]
async fn load_corrupt_json() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.json");

    tokio::fs::write(&path, "not valid json {{{").await.unwrap();
    let (state, sync) = load_state(&path).await;
    assert_eq!(state, SystemState::HomelabActive);
    assert!(sync.is_none());
}

#[tokio::test]
async fn save_creates_parent_dirs() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("nested").join("deep").join("state.json");

    save_state(&path, SystemState::PcActive, None).await;
    let (state, _) = load_state(&path).await;
    assert_eq!(state, SystemState::PcActive);
}

#[tokio::test]
async fn state_json_format() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.json");

    save_state(&path, SystemState::HomelabActive, Some("2024-06-15T12:00:00Z")).await;
    let contents = tokio::fs::read_to_string(&path).await.unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&contents).unwrap();

    assert_eq!(parsed["state"], "homelab_active");
    assert!(parsed["updated_at"].is_string());
    assert_eq!(parsed["last_successful_sync"], "2024-06-15T12:00:00Z");
}
