use std::path::PathBuf;

use thiserror::Error;
use tokio::process::{Child, Command};
use tracing::{info, instrument, warn};

use crate::platform;

#[derive(Debug, Error)]
pub enum ProcessError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("server not running")]
    NotRunning,
    #[error("server already running (pid {0})")]
    AlreadyRunning(u32),
    #[error("server exited with code {0}")]
    ExitFailed(i32),
    #[error("failed to parse start command")]
    InvalidCommand,
}

/// Manages a Minecraft server process.
pub struct McProcessManager {
    server_dir: PathBuf,
    start_command: String,
    child: Option<Child>,
}

impl McProcessManager {
    pub fn new(server_dir: PathBuf, start_command: String) -> Self {
        Self {
            server_dir,
            start_command,
            child: None,
        }
    }

    /// Start the Minecraft server process.
    #[instrument(skip(self), fields(dir = %self.server_dir.display()))]
    pub async fn start(&mut self) -> Result<u32, ProcessError> {
        if let Some(ref child) = self.child {
            if let Some(pid) = child.id() {
                return Err(ProcessError::AlreadyRunning(pid));
            }
        }

        let parts: Vec<&str> = self.start_command.split_whitespace().collect();
        let (program, args) = parts.split_first().ok_or(ProcessError::InvalidCommand)?;

        let mut cmd = Command::new(program);
        cmd.args(args).current_dir(&self.server_dir);

        platform::configure_process(&mut cmd);

        let child = cmd.spawn()?;
        let pid = child.id().unwrap_or(0);
        info!(pid, command = %self.start_command, "Minecraft server started");

        self.child = Some(child);
        Ok(pid)
    }

    /// Attempt graceful shutdown, then force kill after timeout.
    #[instrument(skip(self))]
    pub async fn stop(&mut self, timeout: std::time::Duration) -> Result<i32, ProcessError> {
        let child = self.child.as_mut().ok_or(ProcessError::NotRunning)?;
        let pid = child.id().unwrap_or(0);

        info!(pid, "Stopping Minecraft server");

        // Try graceful shutdown first via platform-specific method
        if let Some(pid) = child.id() {
            platform::graceful_shutdown(pid).await;
        }

        // Wait for exit with timeout
        let exit = tokio::time::timeout(timeout, child.wait()).await;

        match exit {
            Ok(Ok(status)) => {
                let code = status.code().unwrap_or(-1);
                info!(code, "Minecraft server stopped");
                self.child = None;
                Ok(code)
            }
            _ => {
                warn!(pid, "Graceful shutdown timed out, killing process");
                let _ = child.kill().await;
                let status = child.wait().await?;
                let code = status.code().unwrap_or(-1);
                self.child = None;
                Ok(code)
            }
        }
    }

    /// Check if the server process is still running.
    pub fn is_running(&mut self) -> bool {
        match self.child.as_mut() {
            Some(child) => child.try_wait().ok().flatten().is_none(),
            None => false,
        }
    }

    /// Get the PID of the running server, if any.
    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().and_then(|c| c.id())
    }

    /// Wait for the server process to exit.
    pub async fn wait(&mut self) -> Result<i32, ProcessError> {
        let child = self.child.as_mut().ok_or(ProcessError::NotRunning)?;
        let status = child.wait().await?;
        let code = status.code().unwrap_or(-1);
        self.child = None;
        Ok(code)
    }
}
