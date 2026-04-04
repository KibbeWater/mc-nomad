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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn velocity_command_set_active_serialize() {
        let cmd = VelocityCommand::SetActive { backend: "pc".to_string() };
        let json = serde_json::to_string(&cmd).unwrap();
        assert!(json.contains(r#""type":"SET_ACTIVE""#));
        assert!(json.contains(r#""backend":"pc""#));
    }

    #[test]
    fn velocity_command_set_status_serialize() {
        let cmd = VelocityCommand::SetStatus { status: ProxyStatus::Migrating };
        let json = serde_json::to_string(&cmd).unwrap();
        assert!(json.contains(r#""type":"SET_STATUS""#));
        assert!(json.contains(r#""status":"migrating""#));
    }

    #[test]
    fn velocity_command_get_status_serialize() {
        let cmd = VelocityCommand::GetStatus;
        let json = serde_json::to_string(&cmd).unwrap();
        assert!(json.contains(r#""type":"GET_STATUS""#));
    }

    #[test]
    fn velocity_command_get_players_serialize() {
        let cmd = VelocityCommand::GetPlayers;
        let json = serde_json::to_string(&cmd).unwrap();
        assert!(json.contains(r#""type":"GET_PLAYERS""#));
    }

    #[test]
    fn velocity_command_roundtrip() {
        let commands = vec![
            VelocityCommand::SetActive { backend: "homelab".to_string() },
            VelocityCommand::SetStatus { status: ProxyStatus::Online },
            VelocityCommand::GetStatus,
            VelocityCommand::GetPlayers,
        ];
        for cmd in commands {
            let json = serde_json::to_string(&cmd).unwrap();
            let decoded: VelocityCommand = serde_json::from_str(&json).unwrap();
            assert_eq!(serde_json::to_string(&decoded).unwrap(), json);
        }
    }

    #[test]
    fn velocity_response_ok_serialize() {
        let resp = VelocityResponse::Ok;
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains(r#""type":"OK""#));
    }

    #[test]
    fn velocity_response_error_serialize() {
        let resp = VelocityResponse::Error { message: "something broke".to_string() };
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains(r#""type":"ERROR""#));
        assert!(json.contains("something broke"));
    }

    #[test]
    fn velocity_response_status_serialize() {
        let resp = VelocityResponse::Status {
            active_backend: "homelab".to_string(),
            player_count: 5,
            status: ProxyStatus::Online,
        };
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains(r#""type":"STATUS""#));
        assert!(json.contains(r#""active_backend":"homelab""#));
        assert!(json.contains(r#""player_count":5"#));
    }

    #[test]
    fn velocity_response_player_event_serialize() {
        let resp = VelocityResponse::PlayerEvent {
            event_type: PlayerEventType::Join,
            player: "Steve".to_string(),
            count: 3,
        };
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains(r#""type":"PLAYER_EVENT""#));
        assert!(json.contains(r#""event_type":"join""#));
        assert!(json.contains(r#""player":"Steve""#));
    }

    #[test]
    fn velocity_response_roundtrip() {
        let responses = vec![
            VelocityResponse::Ok,
            VelocityResponse::Error { message: "fail".to_string() },
            VelocityResponse::Status {
                active_backend: "pc".to_string(),
                player_count: 10,
                status: ProxyStatus::Migrating,
            },
            VelocityResponse::PlayerEvent {
                event_type: PlayerEventType::Leave,
                player: "Alex".to_string(),
                count: 2,
            },
        ];
        for resp in responses {
            let json = serde_json::to_string(&resp).unwrap();
            let decoded: VelocityResponse = serde_json::from_str(&json).unwrap();
            assert_eq!(serde_json::to_string(&decoded).unwrap(), json);
        }
    }

    #[test]
    fn proxy_status_serde() {
        assert_eq!(serde_json::to_string(&ProxyStatus::Online).unwrap(), r#""online""#);
        assert_eq!(serde_json::to_string(&ProxyStatus::Migrating).unwrap(), r#""migrating""#);
        assert_eq!(serde_json::to_string(&ProxyStatus::Offline).unwrap(), r#""offline""#);
        assert_eq!(serde_json::to_string(&ProxyStatus::Unstable).unwrap(), r#""unstable""#);

        for status in [ProxyStatus::Online, ProxyStatus::Migrating, ProxyStatus::Offline, ProxyStatus::Unstable] {
            let json = serde_json::to_string(&status).unwrap();
            let decoded: ProxyStatus = serde_json::from_str(&json).unwrap();
            assert_eq!(status, decoded);
        }
    }

    #[test]
    fn player_event_type_serde() {
        assert_eq!(serde_json::to_string(&PlayerEventType::Join).unwrap(), r#""join""#);
        assert_eq!(serde_json::to_string(&PlayerEventType::Leave).unwrap(), r#""leave""#);

        for evt in [PlayerEventType::Join, PlayerEventType::Leave] {
            let json = serde_json::to_string(&evt).unwrap();
            let decoded: PlayerEventType = serde_json::from_str(&json).unwrap();
            assert_eq!(evt, decoded);
        }
    }
}
