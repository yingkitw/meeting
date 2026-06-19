use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ClientMessage {
    #[serde(rename = "join")]
    Join { room: String, password: Option<String> },
    #[serde(rename = "leave")]
    Leave,
    #[serde(rename = "offer")]
    Offer { sdp: String, target: String },
    #[serde(rename = "answer")]
    Answer { sdp: String, target: String },
    #[serde(rename = "ice")]
    Ice { candidate: String, target: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum ServerMessage {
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
    #[serde(rename = "offer")]
    Offer { sdp: String, peer_id: String },
    #[serde(rename = "answer")]
    Answer { sdp: String, peer_id: String },
    #[serde(rename = "ice")]
    Ice { candidate: String, peer_id: String },
    #[serde(rename = "error")]
    Error { message: String },
}
