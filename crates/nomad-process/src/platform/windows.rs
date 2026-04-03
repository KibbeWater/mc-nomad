use tokio::process::Command;
use tracing::warn;

pub fn configure_process(cmd: &mut Command) {
    // On Windows, child processes are killed when the parent dies by default
    // if using job objects. For now, no special config needed.
    let _ = cmd;
}

pub async fn graceful_shutdown(pid: u32) {
    // Use taskkill /T to kill the process tree
    let result = tokio::process::Command::new("taskkill")
        .args(["/PID", &pid.to_string(), "/T"])
        .output()
        .await;

    if let Err(e) = result {
        warn!(pid, error = %e, "Failed to run taskkill");
    }
}
