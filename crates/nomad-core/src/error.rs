use thiserror::Error;

use crate::state::SystemState;

#[derive(Debug, Error)]
pub enum NomadError {
    #[error("invalid state transition from {from} with trigger {trigger}")]
    InvalidTransition {
        from: SystemState,
        trigger: String,
    },

    #[error("RCON error: {0}")]
    Rcon(String),

    #[error("sync error: {0}")]
    Sync(String),

    #[error("process error: {0}")]
    Process(String),

    #[error("proxy error: {0}")]
    Proxy(String),

    #[error("configuration error: {0}")]
    Config(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("{0}")]
    Other(String),
}
