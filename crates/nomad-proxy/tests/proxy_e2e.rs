use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use nomad_proxy::client::VelocityClient;
use nomad_proxy::protocol::{
    PlayerEventType, ProxyStatus, VelocityCommand, VelocityResponse,
};

async fn bind_random_port() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

async fn handle_one_request(
    stream: &mut tokio::net::TcpStream,
    response: &VelocityResponse,
) -> VelocityCommand {
    let len = stream.read_u32().await.unwrap();
    let mut buf = vec![0u8; len as usize];
    stream.read_exact(&mut buf).await.unwrap();
    let cmd: VelocityCommand = serde_json::from_slice(&buf).unwrap();

    let resp_bytes = serde_json::to_vec(response).unwrap();
    stream.write_u32(resp_bytes.len() as u32).await.unwrap();
    stream.write_all(&resp_bytes).await.unwrap();
    stream.flush().await.unwrap();

    cmd
}

#[tokio::test]
async fn full_migration_proxy_flow() {
    // Simulate the full migration sequence:
    // 1. SetStatus(Migrating)
    // 2. SetActive("pc")
    // 3. SetStatus(Online)
    let (listener, addr) = bind_random_port().await;

    let server = tokio::spawn(async move {
        let mut commands = Vec::new();
        // Each client call opens a new TCP connection
        for _ in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let cmd = handle_one_request(&mut stream, &VelocityResponse::Ok).await;
            commands.push(cmd);
        }
        commands
    });

    let client = VelocityClient::new(addr);

    // Step 1: Set migrating status
    client.set_status(ProxyStatus::Migrating).await.unwrap();
    // Step 2: Switch backend
    client.set_active("pc").await.unwrap();
    // Step 3: Set online status
    client.set_status(ProxyStatus::Online).await.unwrap();

    let commands = server.await.unwrap();
    assert_eq!(commands.len(), 3);

    match &commands[0] {
        VelocityCommand::SetStatus { status } => assert_eq!(*status, ProxyStatus::Migrating),
        other => panic!("expected SetStatus, got {:?}", other),
    }
    match &commands[1] {
        VelocityCommand::SetActive { backend } => assert_eq!(backend, "pc"),
        other => panic!("expected SetActive, got {:?}", other),
    }
    match &commands[2] {
        VelocityCommand::SetStatus { status } => assert_eq!(*status, ProxyStatus::Online),
        other => panic!("expected SetStatus, got {:?}", other),
    }
}

#[tokio::test]
async fn status_query_flow() {
    let (listener, addr) = bind_random_port().await;

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let response = VelocityResponse::Status {
            active_backend: "homelab".to_string(),
            player_count: 3,
            status: ProxyStatus::Online,
        };
        handle_one_request(&mut stream, &response).await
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
            assert_eq!(player_count, 3);
            assert_eq!(status, ProxyStatus::Online);
        }
        other => panic!("expected Status response, got {:?}", other),
    }

    server.await.unwrap();
}

#[tokio::test]
async fn player_count_query() {
    let (listener, addr) = bind_random_port().await;

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let response = VelocityResponse::PlayerEvent {
            event_type: PlayerEventType::Join,
            player: "Steve".to_string(),
            count: 5,
        };
        let cmd = handle_one_request(&mut stream, &response).await;
        match cmd {
            VelocityCommand::GetPlayers => {}
            other => panic!("expected GetPlayers, got {:?}", other),
        }
    });

    let client = VelocityClient::new(addr);
    let resp = client.get_players().await.unwrap();

    match resp {
        VelocityResponse::PlayerEvent {
            event_type,
            player,
            count,
        } => {
            assert_eq!(event_type, PlayerEventType::Join);
            assert_eq!(player, "Steve");
            assert_eq!(count, 5);
        }
        other => panic!("expected PlayerEvent, got {:?}", other),
    }

    server.await.unwrap();
}
