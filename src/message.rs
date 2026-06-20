use serde::{Deserialize, Serialize};

pub const PROTOCOL_VERSION: u32 = 1;

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ClientMessage {
    #[serde(rename = "join")]
    Join { room: String, password: Option<String>, token: Option<String> },
    #[serde(rename = "leave")]
    Leave,
    #[serde(rename = "offer")]
    Offer { sdp: String, target: String },
    #[serde(rename = "answer")]
    Answer { sdp: String, target: String },
    #[serde(rename = "ice")]
    Ice { candidate: String, target: String },
    #[serde(rename = "broadcast")]
    Broadcast { message: String },
    #[serde(rename = "data-channel")]
    DataChannel { target: String, data: String },
    #[serde(rename = "reconnect")]
    Reconnect { peer_id: String, session_token: String },
    #[serde(rename = "breakout")]
    Breakout { name: String },
    #[serde(rename = "return")]
    Return,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ServerMessage {
    #[serde(rename = "welcome")]
    Welcome { peer_id: String, session_token: String },
    #[serde(rename = "joined")]
    Joined {
        peer_id: String,
        room: String,
        peers: Vec<String>,
    },
    #[serde(rename = "history")]
    History { messages: Vec<String> },
    #[serde(rename = "peer-joined")]
    PeerJoined { peer_id: String },
    #[serde(rename = "peer-left")]
    PeerLeft { peer_id: String },
    #[serde(rename = "peer-reconnected")]
    PeerReconnected { peer_id: String },
    #[serde(rename = "reconnected")]
    Reconnected {
        peer_id: String,
        room: String,
        peers: Vec<String>,
    },
    #[serde(rename = "offer")]
    Offer { sdp: String, peer_id: String },
    #[serde(rename = "answer")]
    Answer { sdp: String, peer_id: String },
    #[serde(rename = "ice")]
    Ice { candidate: String, peer_id: String },
    #[serde(rename = "error")]
    Error { message: String },
    #[serde(rename = "kick")]
    Kick { reason: String },
    #[serde(rename = "broadcast")]
    Broadcast { peer_id: String, message: String },
    #[serde(rename = "data-channel")]
    DataChannel { peer_id: String, data: String },
}
