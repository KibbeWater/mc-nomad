use tokio_util::sync::CancellationToken;
use tracing::info;

/// Register OS-level shutdown hooks and return a token that is cancelled on shutdown.
pub fn register_shutdown_hook() -> CancellationToken {
    let token = CancellationToken::new();
    let t = token.clone();

    tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        info!("OS shutdown signal received");
        t.cancel();
    });

    token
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
