use tokio::sync::oneshot;
use tracing::info;

/// Register OS-level shutdown hooks and return a receiver that fires on shutdown.
pub fn register_shutdown_hook() -> oneshot::Receiver<()> {
    let (tx, rx) = oneshot::channel();

    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!("OS shutdown signal received");
        let _ = tx.send(());
    });

    rx
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        let mut sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("failed to register SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }

    #[cfg(windows)]
    {
        // On Windows, ctrl_c handles Ctrl+C and console close events.
        // For full service shutdown support, use the windows-service crate.
        tokio::signal::ctrl_c()
            .await
            .expect("failed to register ctrl-c handler");
    }

    #[cfg(not(any(unix, windows)))]
    {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to register ctrl-c handler");
    }
}
