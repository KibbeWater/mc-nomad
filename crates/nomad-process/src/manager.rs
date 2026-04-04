use std::path::PathBuf;
use std::process::Stdio;

use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tracing::{info, warn};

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
    /// Stdin pipe for sending commands to the server.
    stdin: Option<ChildStdin>,
}

impl McProcessManager {
    pub fn new(server_dir: PathBuf, start_command: String) -> Self {
        Self {
            server_dir,
            start_command,
            child: None,
            stdin: None,
        }
    }

    /// Start the Minecraft server process.
    ///
    /// stdout and stderr are piped and forwarded to tracing with target `"mc_server"`,
    /// so MC output is clearly distinguishable from nomad's own log lines.
    /// stdin is piped so commands can be sent via [`send_command`].
    pub async fn start(&mut self) -> Result<u32, ProcessError> {
        if let Some(pid) = self.child.as_ref().and_then(|c| c.id()) {
            return Err(ProcessError::AlreadyRunning(pid));
        }

        let parts: Vec<&str> = self.start_command.split_whitespace().collect();
        let (program, args) = parts.split_first().ok_or(ProcessError::InvalidCommand)?;

        let mut cmd = Command::new(program);
        cmd.args(args)
            .current_dir(&self.server_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        platform::configure_process(&mut cmd);

        let mut child = cmd.spawn()?;
        let pid = child.id().unwrap_or(0);
        info!(pid, command = %self.start_command, "Minecraft server started");

        // Pipe stdout and stderr through tracing so MC output doesn't interleave with nomad logs.
        // Each line is emitted with target "mc_server" — filter with RUST_LOG=mc_server=off to suppress.
        if let Some(stdout) = child.stdout.take() {
            tokio::spawn(pipe_lines(BufReader::new(stdout)));
        }
        if let Some(stderr) = child.stderr.take() {
            tokio::spawn(pipe_lines(BufReader::new(stderr)));
        }

        self.stdin = child.stdin.take();
        self.child = Some(child);

        Ok(pid)
    }

    /// Send a command line to the running server's stdin (e.g. `"say Hello"`, `"list"`).
    pub async fn send_command(&mut self, command: &str) -> Result<(), ProcessError> {
        let stdin = self.stdin.as_mut().ok_or(ProcessError::NotRunning)?;
        let line = if command.ends_with('\n') {
            command.to_string()
        } else {
            format!("{command}\n")
        };
        stdin.write_all(line.as_bytes()).await?;
        stdin.flush().await?;
        Ok(())
    }

    /// Attempt graceful shutdown, then force kill after timeout.
    pub async fn stop(&mut self, timeout: std::time::Duration) -> Result<i32, ProcessError> {
        let child = self.child.as_mut().ok_or(ProcessError::NotRunning)?;
        let pid = child.id().unwrap_or(0);

        info!(pid, "Stopping Minecraft server");

        // Close stdin so the server sees EOF.
        drop(self.stdin.take());

        // Try graceful shutdown via platform-specific method.
        if let Some(pid) = child.id() {
            platform::graceful_shutdown(pid).await;
        }

        // Wait for exit with timeout.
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

/// Read lines from a piped MC output stream and emit each one through tracing.
/// MC log lines appear as `INFO mc_server: [MC] <line>`, clearly distinct from
/// nomad's own `INFO nomad_coordinator::...` lines.
async fn pipe_lines<R>(reader: BufReader<R>)
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    let mut lines = reader.lines();
    while let Ok(Some(line)) = lines.next_line().await {
        tracing::info!(target: "mc_server", "[MC] {}", line);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_manager_new() {
        let mgr = McProcessManager::new(PathBuf::from("/tmp/server"), "java -jar server.jar".to_string());
        assert_eq!(mgr.server_dir, PathBuf::from("/tmp/server"));
        assert_eq!(mgr.start_command, "java -jar server.jar");
        assert!(mgr.child.is_none());
        assert!(mgr.stdin.is_none());
    }

    #[test]
    fn is_running_no_child() {
        let mut mgr = McProcessManager::new(PathBuf::from("/tmp"), "echo hello".to_string());
        assert!(!mgr.is_running());
    }

    #[test]
    fn pid_no_child() {
        let mgr = McProcessManager::new(PathBuf::from("/tmp"), "echo hello".to_string());
        assert!(mgr.pid().is_none());
    }

    #[tokio::test]
    async fn send_command_not_running() {
        let mut mgr = McProcessManager::new(PathBuf::from("/tmp"), "echo hello".to_string());
        let result = mgr.send_command("test").await;
        assert!(matches!(result, Err(ProcessError::NotRunning)));
    }

    #[tokio::test]
    async fn stop_not_running() {
        let mut mgr = McProcessManager::new(PathBuf::from("/tmp"), "echo hello".to_string());
        let result = mgr.stop(std::time::Duration::from_secs(1)).await;
        assert!(matches!(result, Err(ProcessError::NotRunning)));
    }

    #[tokio::test]
    async fn wait_not_running() {
        let mut mgr = McProcessManager::new(PathBuf::from("/tmp"), "echo hello".to_string());
        let result = mgr.wait().await;
        assert!(matches!(result, Err(ProcessError::NotRunning)));
    }

    #[tokio::test]
    async fn start_and_wait() {
        let mut mgr = McProcessManager::new(PathBuf::from("/tmp"), "echo hello".to_string());
        let pid = mgr.start().await.unwrap();
        assert!(pid > 0);
        let code = mgr.wait().await.unwrap();
        assert_eq!(code, 0);
        assert!(!mgr.is_running());
    }

    #[tokio::test]
    async fn start_already_running() {
        let mut mgr = McProcessManager::new(PathBuf::from("/tmp"), "sleep 10".to_string());
        mgr.start().await.unwrap();
        let result = mgr.start().await;
        assert!(matches!(result, Err(ProcessError::AlreadyRunning(_))));
        // Cleanup
        mgr.stop(std::time::Duration::from_secs(1)).await.unwrap();
    }

    #[tokio::test]
    async fn start_empty_command_returns_invalid() {
        let mut mgr = McProcessManager::new(PathBuf::from("/tmp"), "".to_string());
        let result = mgr.start().await;
        assert!(matches!(result, Err(ProcessError::InvalidCommand)));
    }
}
