use std::collections::{HashMap, HashSet, VecDeque};
use tokio::sync::RwLock;

pub type PeerId = String;
pub type RoomId = String;

const HISTORY_SIZE: usize = 64;

#[derive(Debug, Default)]
pub struct RoomManager {
    rooms: RwLock<HashMap<RoomId, HashSet<PeerId>>>,
    peer_rooms: RwLock<HashMap<PeerId, RoomId>>,
    history: RwLock<HashMap<RoomId, VecDeque<String>>>,
}

impl RoomManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn join(&self, peer: PeerId, room: RoomId) -> Vec<PeerId> {
        let mut rooms = self.rooms.write().await;
        let mut peer_rooms = self.peer_rooms.write().await;

        // Remove from previous room if any
        if let Some(prev) = peer_rooms.remove(&peer) {
            if let Some(peers) = rooms.get_mut(&prev) {
                peers.remove(&peer);
                if peers.is_empty() {
                    rooms.remove(&prev);
                }
            }
        }

        let entry = rooms.entry(room.clone()).or_default();
        let existing: Vec<PeerId> = entry.iter().cloned().collect();
        entry.insert(peer.clone());
        peer_rooms.insert(peer, room);
        existing
    }

    pub async fn leave(&self, peer: &PeerId) -> Option<RoomId> {
        let mut peer_rooms = self.peer_rooms.write().await;
        let mut rooms = self.rooms.write().await;

        let room = peer_rooms.remove(peer)?;
        if let Some(peers) = rooms.get_mut(&room) {
            peers.remove(peer);
            if peers.is_empty() {
                rooms.remove(&room);
                let mut history = self.history.write().await;
                history.remove(&room);
            }
        }
        Some(room)
    }

    pub async fn peers_in_room(&self, room: &RoomId) -> Vec<PeerId> {
        let rooms = self.rooms.read().await;
        rooms
            .get(room)
            .map(|peers| peers.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub async fn remove_peer(&self, peer: &PeerId) -> Option<RoomId> {
        self.leave(peer).await
    }

    pub async fn store_message(&self, room: &RoomId, message: String) {
        let mut history = self.history.write().await;
        let entry = history.entry(room.clone()).or_insert_with(VecDeque::new);
        entry.push_back(message);
        while entry.len() > HISTORY_SIZE {
            entry.pop_front();
        }
    }

    pub async fn room_history(&self, room: &RoomId) -> Vec<String> {
        let history = self.history.read().await;
        history
            .get(room)
            .map(|h| h.iter().cloned().collect())
            .unwrap_or_default()
    }
}
