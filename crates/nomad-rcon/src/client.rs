use std::net::SocketAddr;
use std::sync::atomic::{AtomicI32, Ordering};

use tokio::net::TcpStream;
use tracing::{debug, instrument};

use crate::protocol::{RconError, RconPacket};

/// An async Minecraft RCON client.
pub struct RconClient {
    stream: TcpStream,
    next_id: AtomicI32,
}

impl RconClient {
    /// Connect and authenticate to an RCON server.
    #[instrument(skip(password))]
    pub async fn connect(addr: SocketAddr, password: &str) -> Result<Self, RconError> {
        let stream = TcpStream::connect(addr).await?;
        let mut client = Self {
            stream,
            next_id: AtomicI32::new(1),
        };
        client.authenticate(password).await?;
        Ok(client)
    }

    async fn authenticate(&mut self, password: &str) -> Result<(), RconError> {
        let id = self.next_id();
        let packet = RconPacket::login(id, password);

        let (mut reader, mut writer) = self.stream.split();
        packet.write_to(&mut writer).await?;

        let response = RconPacket::read_from(&mut reader).await?;
        if response.id == -1 {
            return Err(RconError::AuthFailed);
        }
        debug!("RCON authenticated successfully");
        Ok(())
    }

    /// Send a command and return the response body.
    #[instrument(skip(self))]
    pub async fn command(&mut self, cmd: &str) -> Result<String, RconError> {
        let id = self.next_id();
        let packet = RconPacket::command(id, cmd);

        let (mut reader, mut writer) = self.stream.split();
        packet.write_to(&mut writer).await?;

        let response = RconPacket::read_from(&mut reader).await?;
        if response.id != id {
            return Err(RconError::IdMismatch {
                expected: id,
                got: response.id,
            });
        }

        debug!(response = %response.body, "RCON response");
        Ok(response.body)
    }

    fn next_id(&self) -> i32 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }
}
