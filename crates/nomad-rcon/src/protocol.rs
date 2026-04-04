use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const RCON_LOGIN: i32 = 3;
const RCON_COMMAND: i32 = 2;

#[derive(Debug, Error)]
pub enum RconError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("authentication failed")]
    AuthFailed,
    #[error("invalid response (id mismatch: expected {expected}, got {got})")]
    IdMismatch { expected: i32, got: i32 },
    #[error("packet too large ({size} bytes, max 4096)")]
    PacketTooLarge { size: usize },
    #[error("connection closed")]
    ConnectionClosed,
    #[error("save-all timed out after {timeout_secs}s")]
    SaveTimeout { timeout_secs: u64 },
}

#[derive(Debug)]
pub(crate) struct RconPacket {
    pub id: i32,
    pub ptype: i32,
    pub body: String,
}

impl RconPacket {
    pub fn new(id: i32, ptype: i32, body: impl Into<String>) -> Self {
        Self {
            id,
            ptype,
            body: body.into(),
        }
    }

    pub fn login(id: i32, password: impl Into<String>) -> Self {
        Self::new(id, RCON_LOGIN, password)
    }

    pub fn command(id: i32, cmd: impl Into<String>) -> Self {
        Self::new(id, RCON_COMMAND, cmd)
    }

    pub async fn write_to<W: AsyncWriteExt + Unpin>(&self, writer: &mut W) -> Result<(), RconError> {
        let body_bytes = self.body.as_bytes();
        // Packet size = 4 (id) + 4 (type) + body_len + 1 (null) + 1 (null)
        let size = 4 + 4 + body_bytes.len() + 2;

        writer.write_i32_le(size as i32).await?;
        writer.write_i32_le(self.id).await?;
        writer.write_i32_le(self.ptype).await?;
        writer.write_all(body_bytes).await?;
        writer.write_all(&[0, 0]).await?; // two null terminators
        writer.flush().await?;
        Ok(())
    }

    pub async fn read_from<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<Self, RconError> {
        let size = reader.read_i32_le().await?;
        if size < 10 {
            return Err(RconError::ConnectionClosed);
        }
        let size = size as usize;
        if size > 4096 {
            return Err(RconError::PacketTooLarge { size });
        }

        let id = reader.read_i32_le().await?;
        let ptype = reader.read_i32_le().await?;

        let body_len = size - 4 - 4 - 2; // subtract id, type, two nulls
        let mut body_buf = vec![0u8; body_len];
        reader.read_exact(&mut body_buf).await?;

        // Read two null terminators
        let mut pad = [0u8; 2];
        reader.read_exact(&mut pad).await?;

        let body = String::from_utf8_lossy(&body_buf).into_owned();

        Ok(Self { id, ptype, body })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[tokio::test]
    async fn roundtrip_packet() {
        let packet = RconPacket::command(42, "list");

        let mut buf = Vec::new();
        packet.write_to(&mut buf).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = RconPacket::read_from(&mut cursor).await.unwrap();

        assert_eq!(decoded.id, 42);
        assert_eq!(decoded.ptype, RCON_COMMAND);
        assert_eq!(decoded.body, "list");
    }

    #[tokio::test]
    async fn roundtrip_login_packet() {
        let packet = RconPacket::login(1, "my_password");

        let mut buf = Vec::new();
        packet.write_to(&mut buf).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = RconPacket::read_from(&mut cursor).await.unwrap();

        assert_eq!(decoded.id, 1);
        assert_eq!(decoded.ptype, RCON_LOGIN);
        assert_eq!(decoded.body, "my_password");
    }

    #[tokio::test]
    async fn empty_body_packet() {
        let packet = RconPacket::command(10, "");

        let mut buf = Vec::new();
        packet.write_to(&mut buf).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = RconPacket::read_from(&mut cursor).await.unwrap();

        assert_eq!(decoded.id, 10);
        assert_eq!(decoded.body, "");
    }

    #[tokio::test]
    async fn large_body_packet() {
        let body = "A".repeat(4000);
        let packet = RconPacket::command(99, &body);

        let mut buf = Vec::new();
        packet.write_to(&mut buf).await.unwrap();

        let mut cursor = Cursor::new(buf);
        let decoded = RconPacket::read_from(&mut cursor).await.unwrap();

        assert_eq!(decoded.id, 99);
        assert_eq!(decoded.body, body);
    }

    #[tokio::test]
    async fn packet_too_large_error() {
        // Craft a buffer with size field > 4096
        let mut buf = Vec::new();
        buf.extend_from_slice(&5000i32.to_le_bytes()); // size = 5000
        buf.extend_from_slice(&1i32.to_le_bytes());    // id
        buf.extend_from_slice(&2i32.to_le_bytes());    // type
        buf.extend(vec![0u8; 5000 - 8]);               // body + padding

        let mut cursor = Cursor::new(buf);
        let result = RconPacket::read_from(&mut cursor).await;
        assert!(matches!(result, Err(RconError::PacketTooLarge { size: 5000 })));
    }

    #[tokio::test]
    async fn connection_closed_on_small_size() {
        // Craft a buffer with size < 10
        let mut buf = Vec::new();
        buf.extend_from_slice(&5i32.to_le_bytes()); // size = 5

        let mut cursor = Cursor::new(buf);
        let result = RconPacket::read_from(&mut cursor).await;
        assert!(matches!(result, Err(RconError::ConnectionClosed)));
    }

    #[test]
    fn packet_constructors() {
        let login = RconPacket::login(1, "pass");
        assert_eq!(login.ptype, RCON_LOGIN);
        assert_eq!(login.id, 1);
        assert_eq!(login.body, "pass");

        let cmd = RconPacket::command(2, "list");
        assert_eq!(cmd.ptype, RCON_COMMAND);
        assert_eq!(cmd.id, 2);
        assert_eq!(cmd.body, "list");
    }
}
