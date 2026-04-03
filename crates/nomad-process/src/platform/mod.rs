#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

use tokio::process::Command;

/// Apply platform-specific process configuration (process groups, job objects, etc.).
pub fn configure_process(cmd: &mut Command) {
    #[cfg(unix)]
    unix::configure_process(cmd);
    #[cfg(windows)]
    windows::configure_process(cmd);
}

/// Attempt a graceful shutdown of the process.
pub async fn graceful_shutdown(pid: u32) {
    #[cfg(unix)]
    unix::graceful_shutdown(pid).await;
    #[cfg(windows)]
    windows::graceful_shutdown(pid).await;
}
