use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Debug, Default)]
pub struct RoomAuth {
    passwords: Arc<RwLock<HashMap<String, String>>>,
    jwt_secret: Arc<RwLock<Option<String>>>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Claims {
    sub: String,
    room: String,
    exp: usize,
}

impl RoomAuth {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn set_jwt_secret(&self, secret: String) {
        let mut guard = self.jwt_secret.write().await;
        *guard = Some(secret);
    }

    pub async fn set_password(&self, room: String, password: String) {
        let mut passwords = self.passwords.write().await;
        passwords.insert(room, password);
    }

    pub async fn is_authorized(&self, room: &str, password: Option<&str>, token: Option<&str>) -> bool {
        let jwt_secret = self.jwt_secret.read().await;
        if jwt_secret.is_some() {
            if let Some(token_str) = token {
                return self.validate_token(room, token_str, jwt_secret.as_ref().unwrap());
            }
            return false;
        }
        let passwords = self.passwords.read().await;
        match passwords.get(room) {
            Some(expected) => password == Some(expected.as_str()),
            None => true,
        }
    }

    fn validate_token(&self, room: &str, token: &str, secret: &str) -> bool {
        let decoding_key = jsonwebtoken::DecodingKey::from_secret(secret.as_bytes());
        let validation = jsonwebtoken::Validation::new(jsonwebtoken::Algorithm::HS256);
        match jsonwebtoken::decode::<Claims>(token, &decoding_key, &validation) {
            Ok(data) => data.claims.room == room,
            Err(_) => false,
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
