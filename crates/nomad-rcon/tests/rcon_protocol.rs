use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use nomad_rcon::RconClient;

/// Helper: write an RCON response packet to a stream.
async fn write_rcon_response(
    stream: &mut tokio::net::TcpStream,
    id: i32,
    ptype: i32,
    body: &str,
) {
    let body_bytes = body.as_bytes();
    let size = (4 + 4 + body_bytes.len() + 2) as i32;
    stream.write_i32_le(size).await.unwrap();
    stream.write_i32_le(id).await.unwrap();
    stream.write_i32_le(ptype).await.unwrap();
    stream.write_all(body_bytes).await.unwrap();
    stream.write_all(&[0, 0]).await.unwrap();
    stream.flush().await.unwrap();
}

/// Helper: read an RCON request packet from a stream.
async fn read_rcon_request(stream: &mut tokio::net::TcpStream) -> (i32, i32, String) {
    let size = stream.read_i32_le().await.unwrap();
    let id = stream.read_i32_le().await.unwrap();
    let ptype = stream.read_i32_le().await.unwrap();
    let body_len = (size as usize) - 4 - 4 - 2;
    let mut body_buf = vec![0u8; body_len];
    stream.read_exact(&mut body_buf).await.unwrap();
    let mut pad = [0u8; 2];
    stream.read_exact(&mut pad).await.unwrap();
    let body = String::from_utf8_lossy(&body_buf).to_string();
    (id, ptype, body)
}

async fn bind_random_port() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

#[tokio::test]
async fn mock_rcon_server_auth_success() {
    let (listener, addr) = bind_random_port().await;

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        // Read auth request
        let (id, ptype, body) = read_rcon_request(&mut stream).await;
        assert_eq!(ptype, 3); // RCON_LOGIN
        assert_eq!(body, "test_password");
        // Send success (same id back)
        write_rcon_response(&mut stream, id, 2, "").await;
    });

    let client = RconClient::connect(addr, "test_password").await;
    assert!(client.is_ok());
    server.await.unwrap();
}

#[tokio::test]
async fn mock_rcon_server_auth_failure() {
    let (listener, addr) = bind_random_port().await;

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let (_id, _ptype, _body) = read_rcon_request(&mut stream).await;
        // Send auth failure (id = -1)
        write_rcon_response(&mut stream, -1, 2, "").await;
    });

    let result = RconClient::connect(addr, "wrong_password").await;
    assert!(result.is_err());
    server.await.unwrap();
}

#[tokio::test]
async fn mock_rcon_server_command() {
    let (listener, addr) = bind_random_port().await;

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        // Auth handshake
        let (id, _ptype, _body) = read_rcon_request(&mut stream).await;
        write_rcon_response(&mut stream, id, 2, "").await;

        // Command request
        let (id, ptype, body) = read_rcon_request(&mut stream).await;
        assert_eq!(ptype, 2); // RCON_COMMAND
        assert_eq!(body, "list");
        write_rcon_response(&mut stream, id, 0, "There are 3 players online").await;
    });

    let mut client = RconClient::connect(addr, "pass").await.unwrap();
    let response = client.command("list").await.unwrap();
    assert_eq!(response, "There are 3 players online");
    server.await.unwrap();
}

#[tokio::test]
async fn mock_rcon_server_multiple_commands() {
    let (listener, addr) = bind_random_port().await;

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        // Auth
        let (id, _, _) = read_rcon_request(&mut stream).await;
        write_rcon_response(&mut stream, id, 2, "").await;

        // Command 1
        let (id, _, body) = read_rcon_request(&mut stream).await;
        assert_eq!(body, "say hello");
        write_rcon_response(&mut stream, id, 0, "").await;

        // Command 2
        let (id, _, body) = read_rcon_request(&mut stream).await;
        assert_eq!(body, "save-all");
        write_rcon_response(&mut stream, id, 0, "Saving the game").await;
    });

    let mut client = RconClient::connect(addr, "pass").await.unwrap();
    let r1 = client.command("say hello").await.unwrap();
    assert_eq!(r1, "");
    let r2 = client.command("save-all").await.unwrap();
    assert_eq!(r2, "Saving the game");
    server.await.unwrap();
}
