use crate::message::ServerMessage;
use crate::room::RoomId;
use crate::signaling::SignalingServer;
use futures_util::StreamExt;
use redis::AsyncCommands;
use std::sync::Arc;

const REDIS_CHANNEL_PREFIX: &str = "meeting:room";

pub struct ClusterPublisher {
    redis_url: String,
}

impl ClusterPublisher {
    pub fn new(redis_url: String) -> Self {
        Self { redis_url }
    }

    pub async fn publish(&self, room: &RoomId, msg: &ServerMessage) {
        let client = match redis::Client::open(self.redis_url.clone()) {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("Failed to open Redis client: {}", e);
                return;
            }
        };
        let mut conn = match client.get_multiplexed_async_connection().await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!("Failed to connect to Redis: {}", e);
                return;
            }
        };
        let json = match serde_json::to_string(msg) {
            Ok(j) => j,
            Err(e) => {
                tracing::warn!("Failed to serialize cluster message: {}", e);
                return;
            }
        };
        let channel = format!("{}:{}", REDIS_CHANNEL_PREFIX, room);
        if let Err(e) = conn.publish::<_, _, ()>(&channel, &json).await {
            tracing::warn!("Failed to publish to Redis: {}", e);
        }
    }
}

pub async fn run_cluster_subscriber(
    redis_url: String,
    server: Arc<SignalingServer>,
) {
    let client = match redis::Client::open(redis_url.clone()) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("Failed to open Redis client for subscriber: {}", e);
            return;
        }
    };
    let mut pubsub = match client.get_async_pubsub().await {
        Ok(p) => p,
        Err(e) => {
            tracing::error!("Failed to get Redis pubsub: {}", e);
            return;
        }
    };
    if let Err(e) = pubsub.psubscribe(format!("{}:*", REDIS_CHANNEL_PREFIX)).await {
        tracing::error!("Failed to psubscribe to Redis: {}", e);
        return;
    }
    tracing::info!("Cluster subscriber connected to Redis");

    let mut stream = pubsub.on_message();
    while let Some(msg) = stream.next().await {
        let payload: String = match msg.get_payload() {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!("Failed to get Redis message payload: {}", e);
                continue;
            }
        };
        let server_msg: ServerMessage = match serde_json::from_str(&payload) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("Failed to deserialize cluster message: {}", e);
                continue;
            }
        };
        let channel: String = msg.get_channel_name().to_string();
        let room = channel
            .strip_prefix(&format!("{}:", REDIS_CHANNEL_PREFIX))
            .unwrap_or("")
            .to_string();
        if room.is_empty() {
            continue;
        }
        let room_peers = server.room_peers(&room).await;
        for peer_id in room_peers {
            let _ = server.send_to_peer(&peer_id, server_msg.clone()).await;
        }
    }
}
