pub mod chunker;
pub mod engine;
pub mod ignore;
pub mod model;
pub mod net;
pub mod replication;
pub mod store;
pub mod sync;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum HomeDriveError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("Binary codec error: {0}")]
    Postcard(#[from] postcard::Error),

    #[error("Integrity mismatch: expected {expected}, got {actual}")]
    IntegrityMismatch { expected: String, actual: String },

    #[error("Blob not found: {0}")]
    BlobNotFound(String),

    #[error("Storage quota exceeded (needed {needed} bytes, free {free} bytes)")]
    QuotaExceeded { needed: u64, free: u64 },

    #[error("Invalid path: {0}")]
    InvalidPath(String),

    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Conflict detected: {0}")]
    Conflict(String),

    #[error("Network paused: {0}")]
    NetworkPaused(String),

    #[error("Protocol error: {0}")]
    Protocol(String),

    #[error("Peer evicted: {0}")]
    PeerEvicted(String),

    #[error("Internal error: {0}")]
    Internal(String),
}

pub type Result<T> = std::result::Result<T, HomeDriveError>;

/// Ensure the ring rustls CryptoProvider is installed once per process.
pub fn init_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}
