use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug, Default)]
pub struct RoomAuth {
    passwords: Arc<RwLock<HashMap<String, String>>>,
}

impl RoomAuth {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn set_password(&self, room: String, password: String) {
        let mut passwords = self.passwords.write().await;
        passwords.insert(room, password);
    }

    pub async fn is_authorized(&self, room: &str, password: Option<&str>) -> bool {
        let passwords = self.passwords.read().await;
        match passwords.get(room) {
            Some(expected) => password == Some(expected.as_str()),
            None => true,
        }
    }

    pub async fn room_has_password(&self, room: &str) -> bool {
        let passwords = self.passwords.read().await;
        passwords.contains_key(room)
    }

    pub async fn all_passwords(&self) -> HashMap<String, String> {
        let passwords = self.passwords.read().await;
        passwords.clone()
    }
}
