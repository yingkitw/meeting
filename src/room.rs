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
    parent_rooms: RwLock<HashMap<RoomId, RoomId>>,
    locked_rooms: RwLock<HashSet<RoomId>>,
}

impl RoomManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn join(&self, peer: PeerId, room: RoomId) -> Vec<PeerId> {
        let mut rooms = self.rooms.write().await;
        let mut peer_rooms = self.peer_rooms.write().await;

        // Remove from previous room if any
        if let Some(prev) = peer_rooms.remove(&peer)
            && let Some(peers) = rooms.get_mut(&prev)
        {
            peers.remove(&peer);
            if peers.is_empty() {
                rooms.remove(&prev);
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
                let mut parents = self.parent_rooms.write().await;
                parents.remove(&room);
                let mut locked = self.locked_rooms.write().await;
                locked.remove(&room);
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

    pub async fn room_size(&self, room: &RoomId) -> usize {
        let rooms = self.rooms.read().await;
        rooms.get(room).map(|peers| peers.len()).unwrap_or(0)
    }

    pub async fn all_rooms(&self) -> Vec<(RoomId, Vec<PeerId>)> {
        let rooms = self.rooms.read().await;
        rooms
            .iter()
            .map(|(room, peers)| (room.clone(), peers.iter().cloned().collect()))
            .collect()
    }

    pub async fn set_parent(&self, room: RoomId, parent: RoomId) {
        let mut parents = self.parent_rooms.write().await;
        parents.insert(room, parent);
    }

    pub async fn parent_of(&self, room: &RoomId) -> Option<RoomId> {
        let parents = self.parent_rooms.read().await;
        parents.get(room).cloned()
    }

    pub async fn lock_room(&self, room: &RoomId) {
        let mut locked = self.locked_rooms.write().await;
        locked.insert(room.clone());
    }

    pub async fn unlock_room(&self, room: &RoomId) {
        let mut locked = self.locked_rooms.write().await;
        locked.remove(room);
    }

    pub async fn is_locked(&self, room: &RoomId) -> bool {
        let locked = self.locked_rooms.read().await;
        locked.contains(room)
    }
}
