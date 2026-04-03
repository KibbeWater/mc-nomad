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

    /// Send `save-all flush` and wait for the save to complete.
    ///
    /// `save-all flush` blocks the RCON response until the save is fully flushed
    /// to disk (available on Vanilla 1.15+ and Paper). Falls back to `save-all`
    /// with a polling wait if `flush` is not supported.
    ///
    /// Returns the server's response string.
    #[instrument(skip(self))]
    pub async fn save_all_and_wait(
        &mut self,
        timeout: std::time::Duration,
    ) -> Result<String, RconError> {
        // Try save-all flush first — it blocks until the save is done
        let result = tokio::time::timeout(timeout, self.command("save-all flush")).await;

        match result {
            Ok(Ok(response)) => {
                debug!(response = %response, "save-all flush completed");
                Ok(response)
            }
            Ok(Err(e)) => {
                // If flush isn't supported, fall back to regular save-all
                debug!(error = %e, "save-all flush failed, trying regular save-all");
                let response = self.command("save-all").await?;
                // Poll by sending a no-op command; the server processes commands
                // sequentially, so by the time our next command returns, the
                // save-all should be done (or close to it).
                let _ = self.command("list").await;
                Ok(response)
            }
            Err(_) => Err(RconError::SaveTimeout {
                timeout_secs: timeout.as_secs(),
            }),
        }
    }

    fn next_id(&self) -> i32 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }
}
