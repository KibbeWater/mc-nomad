use std::net::SocketAddr;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{debug, instrument};

use crate::protocol::{ProxyStatus, VelocityCommand, VelocityResponse};

#[derive(Debug, thiserror::Error)]
pub enum VelocityClientError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("connection closed")]
    ConnectionClosed,
    #[error("Velocity plugin error: {0}")]
    Plugin(String),
}

/// Client for communicating with the Velocity plugin via length-prefixed JSON over TCP.
pub struct VelocityClient {
    addr: SocketAddr,
}

impl VelocityClient {
    pub fn new(addr: SocketAddr) -> Self {
        Self { addr }
    }

    async fn send_command(&self, cmd: &VelocityCommand) -> Result<VelocityResponse, VelocityClientError> {
        let mut stream = TcpStream::connect(self.addr).await?;

        let payload = serde_json::to_vec(cmd)?;
        stream.write_u32(payload.len() as u32).await?;
        stream.write_all(&payload).await?;
        stream.flush().await?;

        let len = stream.read_u32().await?;
        let mut buf = vec![0u8; len as usize];
        stream.read_exact(&mut buf).await?;

        let response: VelocityResponse = serde_json::from_slice(&buf)?;

        if let VelocityResponse::Error { ref message } = response {
            return Err(VelocityClientError::Plugin(message.clone()));
        }

        Ok(response)
    }

    /// Switch the active backend server in Velocity.
    #[instrument(skip(self))]
    pub async fn set_active(&self, backend: &str) -> Result<(), VelocityClientError> {
        let cmd = VelocityCommand::SetActive {
            backend: backend.to_string(),
        };
        self.send_command(&cmd).await?;
        debug!(backend, "Velocity active backend updated");
        Ok(())
    }

    /// Set the proxy status (online, migrating, offline).
    #[instrument(skip(self))]
    pub async fn set_status(&self, status: ProxyStatus) -> Result<(), VelocityClientError> {
        let cmd = VelocityCommand::SetStatus { status };
        self.send_command(&cmd).await?;
        debug!(?status, "Velocity status updated");
        Ok(())
    }

    /// Get current status from the Velocity plugin.
    pub async fn get_status(&self) -> Result<VelocityResponse, VelocityClientError> {
        self.send_command(&VelocityCommand::GetStatus).await
    }

    /// Get connected player information.
    pub async fn get_players(&self) -> Result<VelocityResponse, VelocityClientError> {
        self.send_command(&VelocityCommand::GetPlayers).await
    }
}
