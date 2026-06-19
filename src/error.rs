use thiserror::Error;

#[derive(Debug, Error)]
pub enum SignalingError {
    #[error("peer not found: {0}")]
    PeerNotFound(String),
    #[error("websocket error: {0}")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("send error")]
    SendError,
}

pub type Result<T> = std::result::Result<T, SignalingError>;
