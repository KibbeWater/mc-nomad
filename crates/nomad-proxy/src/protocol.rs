use serde::{Deserialize, Serialize};

/// Messages sent from the coordinator to the Velocity plugin.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum VelocityCommand {
    #[serde(rename = "SET_ACTIVE")]
    SetActive { backend: String },
    #[serde(rename = "SET_STATUS")]
    SetStatus { status: ProxyStatus },
    #[serde(rename = "GET_STATUS")]
    GetStatus,
    #[serde(rename = "GET_PLAYERS")]
    GetPlayers,
}

/// Messages sent from the Velocity plugin to the coordinator.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum VelocityResponse {
    #[serde(rename = "STATUS")]
    Status {
        active_backend: String,
        player_count: u32,
        status: ProxyStatus,
    },
    #[serde(rename = "PLAYER_EVENT")]
    PlayerEvent {
        event_type: PlayerEventType,
        player: String,
        count: u32,
    },
    #[serde(rename = "OK")]
    Ok,
    #[serde(rename = "ERROR")]
    Error { message: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyStatus {
    Online,
    Migrating,
    Offline,
    /// No server is running; players are rejected with an operator error.
    Unstable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PlayerEventType {
    Join,
    Leave,
}
