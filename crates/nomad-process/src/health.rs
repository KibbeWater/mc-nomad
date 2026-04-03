use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::debug;

/// Check if a Minecraft server is ready by performing a Server List Ping (SLP).
///
/// This is more reliable than a raw TCP connect because Java opens the listening
/// socket before the MC server is fully loaded.
pub async fn check_server_ready(addr: SocketAddr, timeout: Duration) -> bool {
    let result = tokio::time::timeout(timeout, slp_handshake(addr)).await;
    matches!(result, Ok(Ok(true)))
}

/// Perform a minimal Minecraft SLP handshake.
///
/// Protocol: send a Handshake packet (id=0x00) with next_state=1 (status),
/// then a Status Request packet (id=0x00), and read the Status Response.
async fn slp_handshake(addr: SocketAddr) -> std::io::Result<bool> {
    let mut stream = TcpStream::connect(addr).await?;
    stream.set_nodelay(true)?;

    // Build Handshake packet
    let host = addr.ip().to_string();
    let port = addr.port();

    let mut handshake_data = Vec::new();
    // Packet ID: 0x00
    write_varint(&mut handshake_data, 0x00);
    // Protocol version: -1 (use for SLP)
    write_varint(&mut handshake_data, -1i32 as u32 as i32);
    // Server address
    write_varint(&mut handshake_data, host.len() as i32);
    handshake_data.extend_from_slice(host.as_bytes());
    // Server port
    handshake_data.extend_from_slice(&port.to_be_bytes());
    // Next state: 1 (status)
    write_varint(&mut handshake_data, 1);

    // Send length-prefixed Handshake
    let mut packet = Vec::new();
    write_varint(&mut packet, handshake_data.len() as i32);
    packet.extend_from_slice(&handshake_data);
    stream.write_all(&packet).await?;

    // Send Status Request (packet id 0x00, no fields)
    let mut status_req = Vec::new();
    write_varint(&mut status_req, 1); // length: just the packet id
    write_varint(&mut status_req, 0x00); // packet id
    stream.write_all(&status_req).await?;
    stream.flush().await?;

    // Read Status Response
    let _length = read_varint(&mut stream).await?;
    let packet_id = read_varint(&mut stream).await?;

    if packet_id != 0x00 {
        return Ok(false);
    }

    // Read JSON string length (don't need the full string, just need to know it arrived)
    let json_len = read_varint(&mut stream).await?;
    debug!(json_len, "Server responded to SLP");

    Ok(json_len > 0)
}

fn write_varint(buf: &mut Vec<u8>, mut value: i32) {
    loop {
        let mut byte = (value & 0x7F) as u8;
        value = ((value as u32) >> 7) as i32;
        if value != 0 {
            byte |= 0x80;
        }
        buf.push(byte);
        if value == 0 {
            break;
        }
    }
}

async fn read_varint<R: AsyncReadExt + Unpin>(reader: &mut R) -> std::io::Result<i32> {
    let mut result: i32 = 0;
    let mut shift = 0;
    loop {
        let byte = reader.read_u8().await?;
        result |= ((byte & 0x7F) as i32) << shift;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift >= 32 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "VarInt too long",
            ));
        }
    }
    Ok(result)
}
