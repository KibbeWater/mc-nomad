//! Contract tests for the state persistence JSON format.
//!
//! The coordinator's `state_persist` module is private, so these tests verify
//! the JSON file format contract: if the coordinator writes a state file in a
//! certain format, then reading it back should produce the expected state.
//!
//! This ensures forward/backward compatibility of the persisted state format.

use nomad_core::state::SystemState;
use tempfile::TempDir;

/// The persisted JSON format that the coordinator reads/writes.
/// Must stay in sync with `state_persist::PersistedState`.
#[derive(serde::Serialize, serde::Deserialize)]
struct PersistedState {
    state: SystemState,
    updated_at: String,
    #[serde(default)]
    last_successful_sync: Option<String>,
}

#[test]
fn json_format_homelab_active() {
    let persisted = PersistedState {
        state: SystemState::HomelabActive,
        updated_at: "2024-01-01T00:00:00Z".to_string(),
        last_successful_sync: None,
    };
    let json = serde_json::to_string_pretty(&persisted).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

    assert_eq!(parsed["state"], "homelab_active");
    assert_eq!(parsed["updated_at"], "2024-01-01T00:00:00Z");
    assert!(parsed.get("last_successful_sync").is_none() || parsed["last_successful_sync"].is_null());
}

#[test]
fn json_format_pc_active_with_sync() {
    let persisted = PersistedState {
        state: SystemState::PcActive,
        updated_at: "2024-06-15T12:00:00Z".to_string(),
        last_successful_sync: Some("2024-06-15T11:55:00Z".to_string()),
    };
    let json = serde_json::to_string_pretty(&persisted).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();

    assert_eq!(parsed["state"], "pc_active");
    assert_eq!(parsed["last_successful_sync"], "2024-06-15T11:55:00Z");
}

#[test]
fn json_format_unstable_roundtrip() {
    let original = PersistedState {
        state: SystemState::Unstable,
        updated_at: "2024-01-01T00:00:00Z".to_string(),
        last_successful_sync: None,
    };
    let json = serde_json::to_string(&original).unwrap();
    let decoded: PersistedState = serde_json::from_str(&json).unwrap();
    assert_eq!(decoded.state, SystemState::Unstable);
}

#[test]
fn json_format_all_states_roundtrip() {
    for state in [
        SystemState::HomelabActive,
        SystemState::MigratingToPc,
        SystemState::PcActive,
        SystemState::MigratingToHomelab,
        SystemState::Unstable,
    ] {
        let persisted = PersistedState {
            state,
            updated_at: "2024-01-01T00:00:00Z".to_string(),
            last_successful_sync: None,
        };
        let json = serde_json::to_string(&persisted).unwrap();
        let decoded: PersistedState = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.state, state, "Roundtrip failed for {:?}", state);
    }
}

#[test]
fn json_format_degraded_alias_deserializes_as_unstable() {
    // Legacy "degraded" state should deserialize as Unstable
    let json = r#"{"state":"degraded","updated_at":"2024-01-01T00:00:00Z"}"#;
    let decoded: PersistedState = serde_json::from_str(json).unwrap();
    assert_eq!(decoded.state, SystemState::Unstable);
}

#[test]
fn json_format_missing_sync_field_defaults_to_none() {
    let json = r#"{"state":"homelab_active","updated_at":"2024-01-01T00:00:00Z"}"#;
    let decoded: PersistedState = serde_json::from_str(json).unwrap();
    assert!(decoded.last_successful_sync.is_none());
}

#[tokio::test]
async fn file_roundtrip_write_read() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("state.json");

    let persisted = PersistedState {
        state: SystemState::PcActive,
        updated_at: chrono::Utc::now().to_rfc3339(),
        last_successful_sync: Some("2024-06-15T12:00:00Z".to_string()),
    };
    let json = serde_json::to_string_pretty(&persisted).unwrap();
    tokio::fs::write(&path, &json).await.unwrap();

    let contents = tokio::fs::read_to_string(&path).await.unwrap();
    let loaded: PersistedState = serde_json::from_str(&contents).unwrap();
    assert_eq!(loaded.state, SystemState::PcActive);
    assert_eq!(loaded.last_successful_sync.as_deref(), Some("2024-06-15T12:00:00Z"));
}
