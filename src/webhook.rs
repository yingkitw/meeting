use std::collections::HashMap;

#[derive(Debug, Clone)]
pub struct WebhookClient {
    url: String,
    client: reqwest::Client,
}

impl WebhookClient {
    pub fn new(url: String) -> Self {
        let client = reqwest::Client::new();
        Self { url, client }
    }

    pub async fn send_event(&self, event: &str, payload: HashMap<String, serde_json::Value>) {
        let body = serde_json::json!({
            "event": event,
            "payload": payload,
        });
        if let Err(e) = self.client.post(&self.url).json(&body).send().await {
            tracing::warn!("Webhook failed for {}: {}", event, e);
        }
    }

    pub async fn peer_joined(&self, room: &str, peer_id: &str) {
        let mut payload = HashMap::new();
        payload.insert("room".to_string(), serde_json::json!(room));
        payload.insert("peer_id".to_string(), serde_json::json!(peer_id));
        self.send_event("peer_joined", payload).await;
    }

    pub async fn peer_left(&self, room: &str, peer_id: &str) {
        let mut payload = HashMap::new();
        payload.insert("room".to_string(), serde_json::json!(room));
        payload.insert("peer_id".to_string(), serde_json::json!(peer_id));
        self.send_event("peer_left", payload).await;
    }

    pub async fn room_created(&self, room: &str) {
        let mut payload = HashMap::new();
        payload.insert("room".to_string(), serde_json::json!(room));
        self.send_event("room_created", payload).await;
    }

    pub async fn room_destroyed(&self, room: &str) {
        let mut payload = HashMap::new();
        payload.insert("room".to_string(), serde_json::json!(room));
        self.send_event("room_destroyed", payload).await;
    }
}
