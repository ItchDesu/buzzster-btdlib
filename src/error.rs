// src/error.rs — BTDLib canonical error type.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum BtdError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Protocol error: {0}")]
    Protocol(#[from] btproto::error::BtError),

    #[error("Storage error: {0}")]
    Storage(#[from] rusqlite::Error),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("Timeout occurred")]
    Timeout,

    #[error("Authentication failed: {0}")]
    AuthFailed(String),

    #[error("Internal channel send/recv error: {0}")]
    Channel(String),

    #[error("Client is in offline mode")]
    OfflineMode,

    #[error("Operation rejected: {0}")]
    Rejected(String),

    #[error("Client not running")]
    NotRunning,

    #[error("Internal error: {0}")]
    Internal(String),
}

pub type BtdResult<T> = Result<T, BtdError>;
