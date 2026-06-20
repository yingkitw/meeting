use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Instant;
use tokio::sync::RwLock;

pub type PeerId = String;
pub type RoomId = String;

const HISTORY_SIZE: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PeerRole {
    Participant,
    Moderator,
}

#[derive(Debug, Default)]
pub struct RoomManager {
    rooms: RwLock<HashMap<RoomId, HashSet<PeerId>>>,
    peer_rooms: RwLock<HashMap<PeerId, RoomId>>,
    history: RwLock<HashMap<RoomId, VecDeque<String>>>,
    parent_rooms: RwLock<HashMap<RoomId, RoomId>>,
    locked_rooms: RwLock<HashSet<RoomId>>,
    lobby_rooms: RwLock<HashSet<RoomId>>,
    waiting_peers: RwLock<HashMap<RoomId, HashSet<PeerId>>>,
    waiting_peer_rooms: RwLock<HashMap<PeerId, RoomId>>,
    metadata: RwLock<HashMap<RoomId, String>>,
    peer_roles: RwLock<HashMap<RoomId, HashMap<PeerId, PeerRole>>>,
    room_activity: RwLock<HashMap<RoomId, Instant>>,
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

        let is_new_room = !rooms.contains_key(&room);
        let entry = rooms.entry(room.clone()).or_default();
        let existing: Vec<PeerId> = entry.iter().cloned().collect();
        entry.insert(peer.clone());
        peer_rooms.insert(peer.clone(), room.clone());

        // Update activity timestamp
        {
            let mut activity = self.room_activity.write().await;
            activity.insert(room.clone(), Instant::now());
        }

        // Assign role: first peer in room becomes moderator, others are participants
        let mut roles = self.peer_roles.write().await;
        let room_roles = roles.entry(room).or_default();
        if is_new_room || room_roles.is_empty() {
            room_roles.insert(peer, PeerRole::Moderator);
        } else {
            room_roles.insert(peer, PeerRole::Participant);
        }

        existing
    }

    pub async fn leave(&self, peer: &PeerId) -> Option<RoomId> {
        let mut peer_rooms = self.peer_rooms.write().await;
        let mut rooms = self.rooms.write().await;

        let room = peer_rooms.remove(peer)?;
        if let Some(peers) = rooms.get_mut(&room) {
            peers.remove(peer);
            {
                let mut roles = self.peer_roles.write().await;
                if let Some(room_roles) = roles.get_mut(&room) {
                    room_roles.remove(peer);
                }
            }
            if peers.is_empty() {
                rooms.remove(&room);
                let mut history = self.history.write().await;
                history.remove(&room);
                let mut parents = self.parent_rooms.write().await;
                parents.remove(&room);
                let mut locked = self.locked_rooms.write().await;
                locked.remove(&room);
                let mut lobby = self.lobby_rooms.write().await;
                lobby.remove(&room);
                let mut waiting = self.waiting_peers.write().await;
                waiting.remove(&room);
                let mut metadata = self.metadata.write().await;
                metadata.remove(&room);
                let mut roles = self.peer_roles.write().await;
                roles.remove(&room);
                let mut activity = self.room_activity.write().await;
                activity.remove(&room);
            } else {
                let mut activity = self.room_activity.write().await;
                activity.insert(room.clone(), Instant::now());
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
        let mut activity = self.room_activity.write().await;
        activity.insert(room.clone(), Instant::now());
    }

    pub async fn cleanup_idle_rooms(&self, max_idle_secs: u64) -> Vec<RoomId> {
        if max_idle_secs == 0 {
            return Vec::new();
        }
        let activity = self.room_activity.read().await;
        let now = Instant::now();
        let threshold = std::time::Duration::from_secs(max_idle_secs);
        let idle: Vec<RoomId> = activity
            .iter()
            .filter(|(_, ts)| now.duration_since(**ts) > threshold)
            .map(|(room, _)| room.clone())
            .collect();
        idle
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

    pub async fn enable_lobby(&self, room: &RoomId) {
        let mut lobby = self.lobby_rooms.write().await;
        lobby.insert(room.clone());
    }

    pub async fn disable_lobby(&self, room: &RoomId) {
        let mut lobby = self.lobby_rooms.write().await;
        lobby.remove(room);
    }

    pub async fn is_lobby(&self, room: &RoomId) -> bool {
        let lobby = self.lobby_rooms.read().await;
        lobby.contains(room)
    }

    pub async fn add_waiting(&self, room: &RoomId, peer: PeerId) {
        let mut waiting = self.waiting_peers.write().await;
        waiting.entry(room.clone()).or_default().insert(peer.clone());
        let mut waiting_rooms = self.waiting_peer_rooms.write().await;
        waiting_rooms.insert(peer, room.clone());
    }

    pub async fn remove_waiting(&self, room: &RoomId, peer: &PeerId) {
        let mut waiting = self.waiting_peers.write().await;
        if let Some(set) = waiting.get_mut(room) {
            set.remove(peer);
            if set.is_empty() {
                waiting.remove(room);
            }
        }
        let mut waiting_rooms = self.waiting_peer_rooms.write().await;
        waiting_rooms.remove(peer);
    }

    pub async fn is_waiting(&self, room: &RoomId, peer: &PeerId) -> bool {
        let waiting = self.waiting_peers.read().await;
        waiting.get(room).map(|s| s.contains(peer)).unwrap_or(false)
    }

    pub async fn waiting_in_room(&self, room: &RoomId) -> Vec<PeerId> {
        let waiting = self.waiting_peers.read().await;
        waiting.get(room).map(|s| s.iter().cloned().collect()).unwrap_or_default()
    }

    pub async fn waiting_room_of(&self, peer: &PeerId) -> Option<RoomId> {
        let waiting_rooms = self.waiting_peer_rooms.read().await;
        waiting_rooms.get(peer).cloned()
    }

    pub async fn leave_waiting(&self, peer: &PeerId) -> Option<RoomId> {
        let room = self.waiting_room_of(peer).await;
        if let Some(ref room_id) = room {
            self.remove_waiting(room_id, peer).await;
        }
        room
    }

    pub async fn set_metadata(&self, room: &RoomId, data: String) {
        let mut metadata = self.metadata.write().await;
        metadata.insert(room.clone(), data);
    }

    pub async fn get_metadata(&self, room: &RoomId) -> Option<String> {
        let metadata = self.metadata.read().await;
        metadata.get(room).cloned()
    }

    pub async fn clear_metadata(&self, room: &RoomId) {
        let mut metadata = self.metadata.write().await;
        metadata.remove(room);
    }

    pub async fn get_peer_role(&self, room: &RoomId, peer: &PeerId) -> Option<PeerRole> {
        let roles = self.peer_roles.read().await;
        roles.get(room).and_then(|r| r.get(peer).copied())
    }

    pub async fn set_peer_role(&self, room: &RoomId, peer: &PeerId, role: PeerRole) {
        let mut roles = self.peer_roles.write().await;
        if let Some(room_roles) = roles.get_mut(room) {
            room_roles.insert(peer.clone(), role);
        }
    }

    pub async fn is_moderator(&self, room: &RoomId, peer: &PeerId) -> bool {
        self.get_peer_role(room, peer).await == Some(PeerRole::Moderator)
    }
}
