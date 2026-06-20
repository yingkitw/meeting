use thiserror::Error;

#[derive(Debug, Error)]
pub enum SignalingError {
    #[error("peer not found: {0}")]
    PeerNotFound(String),
    #[error("websocket error: {0}")]
    WebSocket(Box<tokio_tungstenite::tungstenite::Error>),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("send error")]
    SendError,
    #[error("protocol version mismatch: expected {expected}, got {got}")]
    VersionMismatch { expected: u32, got: u32 },
    #[error("serialization error: {0}")]
    Serialization(serde_json::Error),
    #[error("room is locked: {0}")]
    RoomLocked(String),
}

impl From<tokio_tungstenite::tungstenite::Error> for SignalingError {
    fn from(err: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::WebSocket(Box::new(err))
    }
}

pub type Result<T> = std::result::Result<T, SignalingError>;
