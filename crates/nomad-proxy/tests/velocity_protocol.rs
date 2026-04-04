use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use nomad_proxy::client::VelocityClient;
use nomad_proxy::protocol::{ProxyStatus, VelocityCommand, VelocityResponse};

async fn bind_random_port() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

/// Mock velocity plugin: reads a length-prefixed JSON command, sends a length-prefixed JSON response.
async fn mock_velocity_handler(
    listener: TcpListener,
    response: VelocityResponse,
) -> VelocityCommand {
    let (mut stream, _) = listener.accept().await.unwrap();

    // Read command
    let len = stream.read_u32().await.unwrap();
    let mut buf = vec![0u8; len as usize];
    stream.read_exact(&mut buf).await.unwrap();
    let cmd: VelocityCommand = serde_json::from_slice(&buf).unwrap();

    // Send response
    let resp_bytes = serde_json::to_vec(&response).unwrap();
    stream.write_u32(resp_bytes.len() as u32).await.unwrap();
    stream.write_all(&resp_bytes).await.unwrap();
    stream.flush().await.unwrap();

    cmd
}

#[tokio::test]
async fn mock_velocity_plugin_set_active() {
    let (listener, addr) = bind_random_port().await;

    let server = tokio::spawn(async move {
        mock_velocity_handler(listener, VelocityResponse::Ok).await
    });

    let client = VelocityClient::new(addr);
    client.set_active("pc").await.unwrap();

    let cmd = server.await.unwrap();
    match cmd {
        VelocityCommand::SetActive { backend } => assert_eq!(backend, "pc"),
        other => panic!("expected SetActive, got {:?}", other),
    }
}

#[tokio::test]
async fn mock_velocity_plugin_set_status() {
    let (listener, addr) = bind_random_port().await;

    let server = tokio::spawn(async move {
        mock_velocity_handler(listener, VelocityResponse::Ok).await
    });

    let client = VelocityClient::new(addr);
    client.set_status(ProxyStatus::Migrating).await.unwrap();

    let cmd = server.await.unwrap();
    match cmd {
        VelocityCommand::SetStatus { status } => assert_eq!(status, ProxyStatus::Migrating),
        other => panic!("expected SetStatus, got {:?}", other),
    }
}

#[tokio::test]
async fn mock_velocity_plugin_get_status() {
    let (listener, addr) = bind_random_port().await;

    let response = VelocityResponse::Status {
        active_backend: "homelab".to_string(),
        player_count: 5,
        status: ProxyStatus::Online,
    };

    let server = tokio::spawn(async move {
        mock_velocity_handler(listener, response).await
    });

    let client = VelocityClient::new(addr);
    let resp = client.get_status().await.unwrap();

    match resp {
        VelocityResponse::Status {
            active_backend,
            player_count,
            status,
        } => {
            assert_eq!(active_backend, "homelab");
            assert_eq!(player_count, 5);
            assert_eq!(status, ProxyStatus::Online);
        }
        other => panic!("expected Status, got {:?}", other),
    }

    server.await.unwrap();
}

#[tokio::test]
async fn mock_velocity_plugin_error_response() {
    let (listener, addr) = bind_random_port().await;

    let response = VelocityResponse::Error {
        message: "backend not found".to_string(),
    };

    let _server = tokio::spawn(async move {
        mock_velocity_handler(listener, response).await
    });

    let client = VelocityClient::new(addr);
    let result = client.set_active("nonexistent").await;
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("backend not found"));
}

#[tokio::test]
async fn mock_velocity_plugin_connection_refused() {
    // Use an address where nothing is listening
    let addr: SocketAddr = "127.0.0.1:1".parse().unwrap();
    let client = VelocityClient::new(addr);
    let result = client.get_status().await;
    assert!(result.is_err());
}
