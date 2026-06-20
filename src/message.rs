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
    #[serde(rename = "e2ee-key")]
    E2EEKey { key: String },
    #[serde(rename = "subscribe")]
    Subscribe { peer_id: String },
    #[serde(rename = "unsubscribe")]
    Unsubscribe { peer_id: String },
    #[serde(rename = "speaking")]
    Speaking { active: bool },
    #[serde(rename = "screen-share")]
    ScreenShare { active: bool },
    #[serde(rename = "layers")]
    Layers { target: String, layers: Vec<String> },
    #[serde(rename = "bandwidth")]
    Bandwidth { target: String, bitrate: u32 },
    #[serde(rename = "presence")]
    Presence { display_name: Option<String>, role: Option<String>, avatar: Option<String> },
    #[serde(rename = "lock")]
    Lock,
    #[serde(rename = "unlock")]
    Unlock,
    #[serde(rename = "kick")]
    Kick { peer_id: String },
    #[serde(rename = "lobby")]
    Lobby { enabled: bool },
    #[serde(rename = "admit")]
    Admit { peer_id: String },
    #[serde(rename = "deny")]
    Deny { peer_id: String },
    #[serde(rename = "raise-hand")]
    RaiseHand { active: bool },
    #[serde(rename = "reaction")]
    Reaction { emoji: String },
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
        #[serde(skip_serializing_if = "Option::is_none")]
        role: Option<String>,
    },
    #[serde(rename = "history")]
    History { messages: Vec<String> },
    #[serde(rename = "peer-joined")]
    PeerJoined {
        peer_id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        role: Option<String>,
    },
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
    #[serde(rename = "e2ee-key")]
    E2EEKey { peer_id: String, key: String },
    #[serde(rename = "speaking")]
    Speaking { peer_id: String, active: bool },
    #[serde(rename = "screen-share")]
    ScreenShare { peer_id: String, active: bool },
    #[serde(rename = "layers")]
    Layers { peer_id: String, layers: Vec<String> },
    #[serde(rename = "bandwidth")]
    Bandwidth { peer_id: String, bitrate: u32 },
    #[serde(rename = "presence")]
    Presence { peer_id: String, display_name: Option<String>, role: Option<String>, avatar: Option<String> },
    #[serde(rename = "locked")]
    Locked { room: String },
    #[serde(rename = "unlocked")]
    Unlocked { room: String },
    #[serde(rename = "kicked")]
    Kicked { peer_id: String, reason: String },
    #[serde(rename = "waiting")]
    Waiting { peer_id: String },
    #[serde(rename = "denied")]
    Denied { reason: String },
    #[serde(rename = "raise-hand")]
    RaiseHand { peer_id: String, active: bool },
    #[serde(rename = "reaction")]
    Reaction { peer_id: String, emoji: String },
}
