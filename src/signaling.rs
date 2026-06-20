use crate::auth::RoomAuth;
use crate::cluster::ClusterPublisher;
use crate::error::{Result, SignalingError};
use crate::message::{ClientMessage, ServerMessage, PROTOCOL_VERSION};
use crate::metrics::Metrics;
use crate::plugin::PluginRegistry;
use crate::rate_limiter::{ConnectionRateLimiter, RateLimiter};
use crate::room::{PeerId, RoomId, RoomManager};
use crate::webhook::WebhookClient;
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::WebSocketStream;
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Debug)]
pub struct PeerHandle {
    pub _peer_id: PeerId,
    pub room: Option<RoomId>,
    pub tx: UnboundedSender<ServerMessage>,
    pub session_token: String,
}

#[derive(Debug, Clone)]
struct DisconnectedSession {
    room: RoomId,
    session_token: String,
}

pub struct SignalingServer {
    room_manager: Arc<RoomManager>,
    peers: Arc<tokio::sync::RwLock<std::collections::HashMap<PeerId, PeerHandle>>>,
    metrics: Arc<Metrics>,
    rate_limiter: Arc<RateLimiter>,
    connection_rate_limiter: std::sync::RwLock<Arc<ConnectionRateLimiter>>,
    auth: Arc<RoomAuth>,
    max_room_size: std::sync::atomic::AtomicUsize,
    max_message_size: std::sync::atomic::AtomicUsize,
    ping_interval_secs: std::sync::atomic::AtomicUsize,
    session_grace_period_secs: std::sync::atomic::AtomicUsize,
    room_idle_timeout_secs: std::sync::atomic::AtomicUsize,
    disconnected_sessions: Arc<tokio::sync::RwLock<std::collections::HashMap<PeerId, DisconnectedSession>>>,
    subscriptions: Arc<tokio::sync::RwLock<std::collections::HashMap<PeerId, std::collections::HashSet<PeerId>>>>,
    cluster_publisher: tokio::sync::RwLock<Option<ClusterPublisher>>,
    webhook: tokio::sync::RwLock<Option<WebhookClient>>,
    plugin_registry: std::sync::RwLock<Arc<PluginRegistry>>,
    ice_servers: std::sync::RwLock<serde_json::Value>,
}

impl Default for SignalingServer {
    fn default() -> Self {
        Self::new()
    }
}

impl SignalingServer {
    pub fn new() -> Self {
        Self {
            room_manager: Arc::new(RoomManager::new()),
            peers: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
            metrics: Arc::new(Metrics::new()),
            rate_limiter: Arc::new(RateLimiter::new()),
            connection_rate_limiter: std::sync::RwLock::new(Arc::new(ConnectionRateLimiter::new(0, 0))),
            auth: Arc::new(RoomAuth::new()),
            max_room_size: std::sync::atomic::AtomicUsize::new(0),
            max_message_size: std::sync::atomic::AtomicUsize::new(65536),
            ping_interval_secs: std::sync::atomic::AtomicUsize::new(0),
            session_grace_period_secs: std::sync::atomic::AtomicUsize::new(0),
            room_idle_timeout_secs: std::sync::atomic::AtomicUsize::new(0),
            disconnected_sessions: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
            subscriptions: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
            cluster_publisher: tokio::sync::RwLock::new(None),
            webhook: tokio::sync::RwLock::new(None),
            plugin_registry: std::sync::RwLock::new(Arc::new(PluginRegistry::new())),
            ice_servers: std::sync::RwLock::new(serde_json::json!([
                { "urls": "stun:stun.l.google.com:19302" }
            ])),
        }
    }

    pub fn set_ice_servers(&self, servers: serde_json::Value) {
        let mut guard = self.ice_servers.write().unwrap();
        *guard = servers;
    }

    pub fn get_ice_servers(&self) -> serde_json::Value {
        let guard = self.ice_servers.read().unwrap();
        guard.clone()
    }

    pub fn set_plugin_registry(&self, registry: Arc<PluginRegistry>) {
        let mut guard = self.plugin_registry.write().unwrap();
        *guard = registry;
    }

    pub async fn set_webhook(&self, webhook: WebhookClient) {
        let mut guard = self.webhook.write().await;
        *guard = Some(webhook);
    }

    pub async fn set_cluster_publisher(&self, publisher: ClusterPublisher) {
        let mut guard = self.cluster_publisher.write().await;
        *guard = Some(publisher);
    }

    pub fn set_max_room_size(&self, size: usize) {
        self.max_room_size.store(size, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn set_max_message_size(&self, size: usize) {
        self.max_message_size.store(size, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn set_connection_rate_limiter(&self, limiter: ConnectionRateLimiter) {
        let mut guard = self.connection_rate_limiter.write().unwrap();
        *guard = Arc::new(limiter);
    }

    pub fn connection_rate_limiter(&self) -> Arc<ConnectionRateLimiter> {
        self.connection_rate_limiter.read().unwrap().clone()
    }

    pub fn set_ping_interval(&self, secs: usize) {
        self.ping_interval_secs.store(secs, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn set_session_grace_period(&self, secs: usize) {
        self.session_grace_period_secs.store(secs, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn set_room_idle_timeout(&self, secs: usize) {
        self.room_idle_timeout_secs.store(secs, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn metrics(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    pub fn auth(&self) -> Arc<RoomAuth> {
        self.auth.clone()
    }

    fn plugins(&self) -> Arc<PluginRegistry> {
        self.plugin_registry.read().unwrap().clone()
    }

    async fn peer_room(&self, peer_id: &PeerId) -> Result<Option<RoomId>> {
        let peers = self.peers.read().await;
        let handle = peers.get(peer_id).ok_or_else(|| SignalingError::PeerNotFound(peer_id.clone()))?;
        Ok(handle.room.clone())
    }

    async fn peer_room_opt(&self, peer_id: &PeerId) -> Option<RoomId> {
        let peers = self.peers.read().await;
        peers.get(peer_id).and_then(|h| h.room.clone())
    }

    async fn broadcast_to_room(&self, sender: &PeerId, room_id: &RoomId, msg: ServerMessage) {
        let room_peers = self.room_manager.peers_in_room(room_id).await;
        for other in room_peers {
            if other != *sender
                && self.is_subscribed(&other, sender).await
                && let Some(handle) = self.peers.read().await.get(&other)
            {
                let _ = handle.tx.send(msg.clone());
            }
        }
    }

    #[tracing::instrument(skip(self, stream), fields(peer_id))]
    pub async fn handle_connection<S>(&self, stream: S)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let ws_stream = match tokio_tungstenite::accept_async(stream).await {
            Ok(ws) => ws,
            Err(e) => {
                warn!("WebSocket handshake failed: {}", e);
                return;
            }
        };

        let peer_id = Uuid::new_v4().to_string();
        let session_token = Uuid::new_v4().to_string();
        info!("Peer connected: {}", peer_id);
        self.metrics.peer_connected();

        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<ServerMessage>();
        {
            let mut peers = self.peers.write().await;
            peers.insert(
                peer_id.clone(),
                PeerHandle {
                    _peer_id: peer_id.clone(),
                    room: None,
                    tx: tx.clone(),
                    session_token: session_token.clone(),
                },
            );
        }
        self.plugins().on_connect(&peer_id).await;

        let grace = self.session_grace_period_secs.load(std::sync::atomic::Ordering::Relaxed);
        if grace > 0 {
            let _ = tx.send(ServerMessage::Welcome {
                peer_id: peer_id.clone(),
                session_token: session_token.clone(),
            });
        }

        let result = self.run_peer_loop(peer_id.clone(), ws_stream, rx, tx.clone()).await;
        if let Err(e) = result {
            warn!("Peer {} loop ended: {}", peer_id, e);
        }

        // Cleanup
        let grace = self.session_grace_period_secs.load(std::sync::atomic::Ordering::Relaxed);
        if grace > 0 {
            self.delayed_cleanup_peer(&peer_id, grace).await;
        } else {
            self.cleanup_peer(&peer_id).await;
        }
        self.rate_limiter.remove_peer(&peer_id).await;
        self.metrics.peer_disconnected();
        self.plugins().on_disconnect(&peer_id).await;
        info!("Peer disconnected: {}", peer_id);
    }

    #[tracing::instrument(skip(self, ws_stream, rx, tx), fields(%peer_id))]
    async fn run_peer_loop<S>(
        &self,
        peer_id: PeerId,
        ws_stream: WebSocketStream<S>,
        mut rx: UnboundedReceiver<ServerMessage>,
        tx: UnboundedSender<ServerMessage>,
    ) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (mut write, mut read) = ws_stream.split();

        let ping_secs = self.ping_interval_secs.load(std::sync::atomic::Ordering::Relaxed);
        let mut ping_interval = if ping_secs > 0 {
            Some(tokio::time::interval(tokio::time::Duration::from_secs(ping_secs as u64)))
        } else {
            None
        };

        loop {
            tokio::select! {
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
                            let max_size = self.max_message_size.load(std::sync::atomic::Ordering::Relaxed);
                            if max_size > 0 && text.len() > max_size {
                                let err = ServerMessage::Error {
                                    message: format!("message too large: maximum {} bytes", max_size),
                                };
                                if let Ok(json) = Self::serialize_message(&err) {
                                    let _ = write.send(Message::Text(json.into())).await;
                                }
                                let _ = write.send(Message::Close(None)).await;
                                break;
                            }
                            if !self.rate_limiter.allow(&peer_id).await {
                                self.metrics.rate_limited();
                                let _ = tx.send(ServerMessage::Error {
                                    message: "rate limited".to_string(),
                                });
                                continue;
                            }
                            self.metrics.message_received();
                            if let Err(e) = self.handle_client_message(&peer_id, &tx, &text).await {
                                let _ = tx.send(ServerMessage::Error {
                                    message: e.to_string(),
                                });
                            }
                        }
                        Some(Ok(Message::Close(_))) | Some(Ok(Message::Binary(_))) => {
                            break;
                        }
                        Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Frame(_))) => {}
                        Some(Err(e)) => {
                            return Err(SignalingError::WebSocket(Box::new(e)));
                        }
                        None => break,
                    }
                }
                msg = rx.recv() => {
                    match msg {
                        Some(ServerMessage::Kick { reason }) => {
                            let json = Self::serialize_message(&ServerMessage::Kick { reason })?;
                            self.metrics.message_sent();
                            let _ = write.send(Message::Text(json.into())).await;
                            let _ = write.send(Message::Close(None)).await;
                            break;
                        }
                        Some(server_msg) => {
                            let json = Self::serialize_message(&server_msg)?;
                            self.metrics.message_sent();
                            if let Err(e) = write.send(Message::Text(json.into())).await {
                                return Err(SignalingError::WebSocket(Box::new(e)));
                            }
                        }
                        None => break,
                    }
                }
                _ = async {
                    if let Some(ref mut interval) = ping_interval {
                        interval.tick().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    if let Err(e) = write.send(Message::Ping(vec![].into())).await {
                        return Err(SignalingError::WebSocket(Box::new(e)));
                    }
                }
            }
        }

        Ok(())
    }

    fn serialize_message(msg: &ServerMessage) -> Result<String> {
        let mut value = serde_json::to_value(msg).map_err(SignalingError::Serialization)?;
        if let serde_json::Value::Object(ref mut map) = value {
            map.insert("version".to_string(), serde_json::json!(PROTOCOL_VERSION));
        }
        serde_json::to_string(&value).map_err(SignalingError::Serialization)
    }

    #[tracing::instrument(skip(self, tx, text), fields(%peer_id))]
    async fn handle_client_message(
        &self,
        peer_id: &PeerId,
        tx: &UnboundedSender<ServerMessage>,
        text: &str,
    ) -> Result<()> {
        let value: serde_json::Value = serde_json::from_str(text)?;
        let version = value
            .get("version")
            .and_then(|v| v.as_u64())
            .unwrap_or(1) as u32;
        if version != PROTOCOL_VERSION {
            return Err(SignalingError::VersionMismatch {
                expected: PROTOCOL_VERSION,
                got: version,
            });
        }
        let msg: ClientMessage = serde_json::from_value(value)?;
        self.plugins().on_client_message(peer_id, &msg).await?;

        match msg {
            ClientMessage::Join { room, password, token } => {
                // Set password if room is new and password is provided
                let is_new = !self.auth.room_has_password(&room).await;
                if is_new && password.is_some() {
                    self.auth.set_password(room.clone(), password.clone().unwrap()).await;
                }

                if !self.auth.is_authorized(&room, password.as_deref(), token.as_deref()).await {
                    let _ = tx.send(ServerMessage::Error {
                        message: "unauthorized: incorrect room password".to_string(),
                    });
                    return Ok(());
                }

                let max_size = self.max_room_size.load(std::sync::atomic::Ordering::Relaxed);
                if max_size > 0 {
                    let current_size = self.room_manager.room_size(&room).await;
                    if current_size >= max_size {
                        let _ = tx.send(ServerMessage::Error {
                            message: format!("room full: maximum {} peers", max_size),
                        });
                        return Ok(());
                    }
                }

                if self.room_manager.is_locked(&room).await {
                    let _ = tx.send(ServerMessage::Error {
                        message: "room is locked".to_string(),
                    });
                    return Ok(());
                }

                if self.room_manager.is_lobby(&room).await {
                    self.room_manager.add_waiting(&room, peer_id.clone()).await;
                    let room_peers = self.room_manager.peers_in_room(&room).await;
                    for other in room_peers {
                        if let Some(handle) = self.peers.read().await.get(&other) {
                            let _ = handle.tx.send(ServerMessage::Waiting {
                                peer_id: peer_id.clone(),
                            });
                        }
                    }
                    let _ = tx.send(ServerMessage::Waiting {
                        peer_id: peer_id.clone(),
                    });
                    return Ok(());
                }

                let existing = self.room_manager.join(peer_id.clone(), room.clone()).await;
                if is_new {
                    self.metrics.room_created();
                    let guard = self.webhook.read().await;
                    if let Some(ref wh) = *guard {
                        wh.room_created(&room).await;
                    }
                }

                // Auto-subscribe: new peer subscribes to all existing, and all existing subscribe to new peer
                {
                    let mut subs = self.subscriptions.write().await;
                    let mut new_peer_subs = std::collections::HashSet::new();
                    for other in &existing {
                        new_peer_subs.insert(other.clone());
                        subs.entry(other.clone()).or_default().insert(peer_id.clone());
                    }
                    subs.insert(peer_id.clone(), new_peer_subs);
                }
                let guard = self.webhook.read().await;
                if let Some(ref wh) = *guard {
                    wh.peer_joined(&room, peer_id).await;
                }

                // Update peer handle with room info
                {
                    let mut peers = self.peers.write().await;
                    if let Some(handle) = peers.get_mut(peer_id) {
                        handle.room = Some(room.clone());
                    }
                }

                // Notify existing peers
                for other in &existing {
                    if let Some(handle) = self.peers.read().await.get(other) {
                        let _ = handle
                            .tx
                            .send(ServerMessage::PeerJoined {
                                peer_id: peer_id.clone(),
                                role: self.peer_role(&room, peer_id).await.map(Self::role_string),
                            });
                    }
                }

                // Send joined confirmation
                let _ = tx.send(ServerMessage::Joined {
                    peer_id: peer_id.clone(),
                    room: room.clone(),
                    peers: existing,
                    role: self.peer_role(&room, peer_id).await.map(Self::role_string),
                });

                // Replay message history for late joiner
                let history = self.room_manager.room_history(&room).await;
                if !history.is_empty() {
                    let _ = tx.send(ServerMessage::History { messages: history });
                }

                self.plugins().on_peer_join(&room, peer_id).await;
            }
            ClientMessage::Leave => {
                if let Some(room) = self.room_manager.leave(peer_id).await {
                    let mut peers = self.peers.write().await;
                    if let Some(handle) = peers.get_mut(peer_id) {
                        handle.room = None;
                    }
                    drop(peers);

                    let room_peers = self.room_manager.peers_in_room(&room).await;
                    for other in room_peers {
                        if let Some(handle) = self.peers.read().await.get(&other) {
                            let _ = handle
                                .tx
                                .send(ServerMessage::PeerLeft {
                                    peer_id: peer_id.clone(),
                                });
                        }
                    }
                    self.plugins().on_peer_leave(&room, peer_id).await;
                } else if let Some(room) = self.room_manager.leave_waiting(peer_id).await {
                    // Peer was waiting in a lobby; notify room members
                    let room_peers = self.room_manager.peers_in_room(&room).await;
                    for other in room_peers {
                        if let Some(handle) = self.peers.read().await.get(&other) {
                            let _ = handle
                                .tx
                                .send(ServerMessage::PeerLeft {
                                    peer_id: peer_id.clone(),
                                });
                        }
                    }
                    self.plugins().on_peer_leave(&room, peer_id).await;
                }
            }
            ClientMessage::Offer { sdp, target } => {
                self.store_and_forward(peer_id, target, ServerMessage::Offer {
                    sdp,
                    peer_id: peer_id.clone(),
                }).await?;
            }
            ClientMessage::Answer { sdp, target } => {
                self.store_and_forward(peer_id, target, ServerMessage::Answer {
                    sdp,
                    peer_id: peer_id.clone(),
                }).await?;
            }
            ClientMessage::Ice { candidate, target } => {
                self.store_and_forward(peer_id, target, ServerMessage::Ice {
                    candidate,
                    peer_id: peer_id.clone(),
                }).await?;
            }
            ClientMessage::Broadcast { message } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    let msg = ServerMessage::Broadcast { peer_id: peer_id.clone(), message };
                    let json = serde_json::to_string(&msg).unwrap_or_default();
                    self.room_manager.store_message(&room_id, json).await;
                    self.maybe_publish_to_cluster(&room_id, &msg).await;
                    self.broadcast_to_room(peer_id, &room_id, msg).await;
                }
            }
            ClientMessage::DataChannel { target, data } => {
                self.store_and_forward(peer_id, target, ServerMessage::DataChannel {
                    data,
                    peer_id: peer_id.clone(),
                }).await?;
            }
            ClientMessage::Layers { target, layers } => {
                self.store_and_forward(peer_id, target, ServerMessage::Layers {
                    layers,
                    peer_id: peer_id.clone(),
                }).await?;
            }
            ClientMessage::Bandwidth { target, bitrate } => {
                self.store_and_forward(peer_id, target, ServerMessage::Bandwidth {
                    bitrate,
                    peer_id: peer_id.clone(),
                }).await?;
            }
            ClientMessage::Reconnect { peer_id: reconnect_peer_id, session_token } => {
                self.handle_reconnect(peer_id, tx, reconnect_peer_id, session_token).await;
            }
            ClientMessage::Breakout { name } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    let breakout_room = format!("{}#{}", room_id, name);
                    self.room_manager.set_parent(breakout_room.clone(), room_id.clone()).await;

                    // Leave current room
                    self.room_manager.leave(peer_id).await;
                    {
                        let mut peers = self.peers.write().await;
                        if let Some(handle) = peers.get_mut(peer_id) {
                            handle.room = None;
                        }
                    }
                    let room_peers = self.room_manager.peers_in_room(&room_id).await;
                    for other in room_peers {
                        if let Some(handle) = self.peers.read().await.get(&other) {
                            let _ = handle.tx.send(ServerMessage::PeerLeft {
                                peer_id: peer_id.clone(),
                            });
                        }
                    }
                    self.plugins().on_peer_leave(&room_id, peer_id).await;

                    // Join breakout room
                    let existing = self.room_manager.join(peer_id.clone(), breakout_room.clone()).await;
                    {
                        let mut peers = self.peers.write().await;
                        if let Some(handle) = peers.get_mut(peer_id) {
                            handle.room = Some(breakout_room.clone());
                        }
                    }
                    for other in &existing {
                        if let Some(handle) = self.peers.read().await.get(other) {
                            let _ = handle.tx.send(ServerMessage::PeerJoined {
                                peer_id: peer_id.clone(),
                                role: self.peer_role(&breakout_room, peer_id).await.map(Self::role_string),
                            });
                        }
                    }
                    let _ = tx.send(ServerMessage::Joined {
                        peer_id: peer_id.clone(),
                        room: breakout_room.clone(),
                        peers: existing,
                        role: self.peer_role(&breakout_room, peer_id).await.map(Self::role_string),
                    });
                    self.plugins().on_peer_join(&breakout_room, peer_id).await;
                }
            }
            ClientMessage::Return => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    let parent_room = self.room_manager.parent_of(&room_id).await;
                    if let Some(parent) = parent_room {
                        // Leave breakout room
                        self.room_manager.leave(peer_id).await;
                        {
                            let mut peers = self.peers.write().await;
                            if let Some(handle) = peers.get_mut(peer_id) {
                                handle.room = None;
                            }
                        }
                        let room_peers = self.room_manager.peers_in_room(&room_id).await;
                        for other in room_peers {
                            if let Some(handle) = self.peers.read().await.get(&other) {
                                let _ = handle.tx.send(ServerMessage::PeerLeft {
                                    peer_id: peer_id.clone(),
                                });
                            }
                        }
                        self.plugins().on_peer_leave(&room_id, peer_id).await;

                        // Join parent room
                        let existing = self.room_manager.join(peer_id.clone(), parent.clone()).await;
                        {
                            let mut peers = self.peers.write().await;
                            if let Some(handle) = peers.get_mut(peer_id) {
                                handle.room = Some(parent.clone());
                            }
                        }
                        for other in &existing {
                            if let Some(handle) = self.peers.read().await.get(other) {
                                let _ = handle.tx.send(ServerMessage::PeerJoined {
                                    peer_id: peer_id.clone(),
                                    role: self.peer_role(&parent, peer_id).await.map(Self::role_string),
                                });
                            }
                        }
                        let _ = tx.send(ServerMessage::Joined {
                            peer_id: peer_id.clone(),
                            room: parent.clone(),
                            peers: existing,
                            role: self.peer_role(&parent, peer_id).await.map(Self::role_string),
                        });
                        self.plugins().on_peer_join(&parent, peer_id).await;
                    } else {
                        let _ = tx.send(ServerMessage::Error {
                            message: "not in a breakout room".to_string(),
                        });
                    }
                }
            }
            ClientMessage::Lock => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    if !self.require_moderator(&room_id, peer_id, tx).await {
                        return Ok(());
                    }
                    self.room_manager.lock_room(&room_id).await;
                    let room_peers = self.room_manager.peers_in_room(&room_id).await;
                    for other in room_peers {
                        if let Some(handle) = self.peers.read().await.get(&other) {
                            let _ = handle.tx.send(ServerMessage::Locked {
                                room: room_id.clone(),
                            });
                        }
                    }
                }
            }
            ClientMessage::Unlock => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    if !self.require_moderator(&room_id, peer_id, tx).await {
                        return Ok(());
                    }
                    self.room_manager.unlock_room(&room_id).await;
                    let room_peers = self.room_manager.peers_in_room(&room_id).await;
                    for other in room_peers {
                        if let Some(handle) = self.peers.read().await.get(&other) {
                            let _ = handle.tx.send(ServerMessage::Unlocked {
                                room: room_id.clone(),
                            });
                        }
                    }
                }
            }
            ClientMessage::E2EEKey { key } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    let msg = ServerMessage::E2EEKey { peer_id: peer_id.clone(), key };
                    let json = serde_json::to_string(&msg).unwrap_or_default();
                    self.room_manager.store_message(&room_id, json).await;
                    self.maybe_publish_to_cluster(&room_id, &msg).await;
                    self.broadcast_to_room(peer_id, &room_id, msg).await;
                }
            }
            ClientMessage::Subscribe { peer_id: target } => {
                let mut subs = self.subscriptions.write().await;
                subs.entry(peer_id.clone()).or_default().insert(target.clone());
            }
            ClientMessage::Unsubscribe { peer_id: target } => {
                let mut subs = self.subscriptions.write().await;
                if let Some(set) = subs.get_mut(peer_id) {
                    set.remove(&target);
                }
            }
            ClientMessage::Speaking { active } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    self.broadcast_to_room(peer_id, &room_id, ServerMessage::Speaking { peer_id: peer_id.clone(), active }).await;
                }
            }
            ClientMessage::ScreenShare { active } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    self.broadcast_to_room(peer_id, &room_id, ServerMessage::ScreenShare { peer_id: peer_id.clone(), active }).await;
                }
            }
            ClientMessage::RaiseHand { active } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    self.broadcast_to_room(peer_id, &room_id, ServerMessage::RaiseHand { peer_id: peer_id.clone(), active }).await;
                }
            }
            ClientMessage::Reaction { emoji } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    self.broadcast_to_room(peer_id, &room_id, ServerMessage::Reaction { peer_id: peer_id.clone(), emoji }).await;
                }
            }
            ClientMessage::Presence { display_name, role, avatar } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    self.broadcast_to_room(peer_id, &room_id, ServerMessage::Presence {
                        peer_id: peer_id.clone(),
                        display_name,
                        role,
                        avatar,
                    }).await;
                }
            }
            ClientMessage::Kick { peer_id: target } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    if !self.require_moderator(&room_id, peer_id, tx).await {
                        return Ok(());
                    }
                    // Verify target is in the same room
                    let room_peers = self.room_manager.peers_in_room(&room_id).await;
                    if !room_peers.contains(&target) {
                        let _ = tx.send(ServerMessage::Error {
                            message: format!("peer not found in room: {}", target),
                        });
                        return Ok(());
                    }

                    // Notify the kicked peer
                    if let Some(handle) = self.peers.read().await.get(&target) {
                        let _ = handle.tx.send(ServerMessage::Kick {
                            reason: "kicked by room peer".to_string(),
                        });
                    }

                    // Remove target from room and broadcast kicked event
                    self.room_manager.leave(&target).await;
                    {
                        let mut peers = self.peers.write().await;
                        peers.remove(&target);
                    }

                    let remaining = self.room_manager.peers_in_room(&room_id).await;
                    let is_empty = remaining.is_empty();
                    if is_empty {
                        self.metrics.room_destroyed();
                    }
                    let guard = self.webhook.read().await;
                    if let Some(ref wh) = *guard {
                        wh.peer_left(&room_id, &target).await;
                        if is_empty {
                            wh.room_destroyed(&room_id).await;
                        }
                    }
                    for other in remaining {
                        if let Some(handle) = self.peers.read().await.get(&other) {
                            let _ = handle.tx.send(ServerMessage::Kicked {
                                peer_id: target.clone(),
                                reason: "kicked by room peer".to_string(),
                            });
                        }
                    }
                    self.plugins().on_peer_leave(&room_id, &target).await;
                    {
                        let mut subs = self.subscriptions.write().await;
                        subs.remove(&target);
                        for (_, set) in subs.iter_mut() {
                            set.remove(&target);
                        }
                    }
                }
            }
            ClientMessage::Lobby { enabled } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    if !self.require_moderator(&room_id, peer_id, tx).await {
                        return Ok(());
                    }
                    if enabled {
                        self.room_manager.enable_lobby(&room_id).await;
                    } else {
                        self.room_manager.disable_lobby(&room_id).await;
                    }
                }
            }
            ClientMessage::Admit { peer_id: target } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    if !self.require_moderator(&room_id, peer_id, tx).await {
                        return Ok(());
                    }
                    if !self.room_manager.is_waiting(&room_id, &target).await {
                        let _ = tx.send(ServerMessage::Error {
                            message: format!("peer not waiting: {}", target),
                        });
                        return Ok(());
                    }

                    self.room_manager.remove_waiting(&room_id, &target).await;
                    let existing = self.room_manager.join(target.clone(), room_id.clone()).await;

                    {
                        let mut peers = self.peers.write().await;
                        if let Some(handle) = peers.get_mut(&target) {
                            handle.room = Some(room_id.clone());
                        }
                    }

                    // Auto-subscribe
                    {
                        let mut subs = self.subscriptions.write().await;
                        let mut new_peer_subs = std::collections::HashSet::new();
                        for other in &existing {
                            new_peer_subs.insert(other.clone());
                            subs.entry(other.clone()).or_default().insert(target.clone());
                        }
                        subs.insert(target.clone(), new_peer_subs);
                    }

                    // Notify existing peers
                    for other in &existing {
                        if let Some(handle) = self.peers.read().await.get(other) {
                            let _ = handle.tx.send(ServerMessage::PeerJoined {
                                peer_id: target.clone(),
                                role: self.peer_role(&room_id, &target).await.map(Self::role_string),
                            });
                        }
                    }

                    // Send joined to admitted peer
                    if let Some(handle) = self.peers.read().await.get(&target) {
                        let _ = handle.tx.send(ServerMessage::Joined {
                            peer_id: target.clone(),
                            room: room_id.clone(),
                            peers: existing,
                            role: self.peer_role(&room_id, &target).await.map(Self::role_string),
                        });
                    }

                    // Replay history
                    let history = self.room_manager.room_history(&room_id).await;
                    if !history.is_empty()
                        && let Some(handle) = self.peers.read().await.get(&target)
                    {
                        let _ = handle.tx.send(ServerMessage::History { messages: history });
                    }

                    self.plugins().on_peer_join(&room_id, &target).await;
                }
            }
            ClientMessage::Deny { peer_id: target } => {
                if let Some(room_id) = self.peer_room(peer_id).await? {
                    if !self.require_moderator(&room_id, peer_id, tx).await {
                        return Ok(());
                    }
                    if !self.room_manager.is_waiting(&room_id, &target).await {
                        let _ = tx.send(ServerMessage::Error {
                            message: format!("peer not waiting: {}", target),
                        });
                        return Ok(());
                    }

                    self.room_manager.remove_waiting(&room_id, &target).await;
                    if let Some(handle) = self.peers.read().await.get(&target) {
                        let _ = handle.tx.send(ServerMessage::Denied {
                            reason: "denied by room peer".to_string(),
                        });
                    }
                }
            }
        }

        Ok(())
    }

    async fn handle_reconnect(
        &self,
        new_peer_id: &PeerId,
        tx: &UnboundedSender<ServerMessage>,
        old_peer_id: PeerId,
        token: String,
    ) {
        let session = {
            let sessions = self.disconnected_sessions.read().await;
            sessions.get(&old_peer_id).cloned()
        };

        if let Some(session) = session {
            if session.session_token != token {
                let _ = tx.send(ServerMessage::Error {
                    message: "invalid session token".to_string(),
                });
                return;
            }

            // Remove from disconnected sessions
            {
                let mut sessions = self.disconnected_sessions.write().await;
                sessions.remove(&old_peer_id);
            }

            // Remove the stale new peer placeholder
            {
                let mut peers = self.peers.write().await;
                peers.remove(new_peer_id);
            }

            // Replace the old peer's handle with the new connection
            {
                let mut peers = self.peers.write().await;
                if let Some(handle) = peers.get_mut(&old_peer_id) {
                    handle.tx = tx.clone();
                } else {
                    // Old handle is gone; re-insert
                    peers.insert(
                        old_peer_id.clone(),
                        PeerHandle {
                            _peer_id: old_peer_id.clone(),
                            room: Some(session.room.clone()),
                            tx: tx.clone(),
                            session_token: token.clone(),
                        },
                    );
                }
            }

            let room_peers = self.room_manager.peers_in_room(&session.room).await;
            let other_peers: Vec<String> = room_peers.iter().filter(|p| *p != &old_peer_id).cloned().collect();

            let _ = tx.send(ServerMessage::Reconnected {
                peer_id: old_peer_id.clone(),
                room: session.room.clone(),
                peers: other_peers.clone(),
            });

            // Replay history
            let history = self.room_manager.room_history(&session.room).await;
            if !history.is_empty() {
                let _ = tx.send(ServerMessage::History { messages: history });
            }

            // Notify others
            for other in &other_peers {
                if let Some(handle) = self.peers.read().await.get(other) {
                    let _ = handle.tx.send(ServerMessage::PeerReconnected {
                        peer_id: old_peer_id.clone(),
                    });
                }
            }
        } else {
            let _ = tx.send(ServerMessage::Error {
                message: "session not found or expired".to_string(),
            });
        }
    }

    async fn maybe_publish_to_cluster(&self, room: &RoomId, msg: &ServerMessage) {
        let guard = self.cluster_publisher.read().await;
        if let Some(ref publisher) = *guard {
            publisher.publish(room, msg).await;
        }
    }

    #[tracing::instrument(skip(self, msg), fields(%peer_id, %target))]
    async fn store_and_forward(&self, peer_id: &PeerId, target: PeerId, msg: ServerMessage) -> Result<()> {
        if let Some(room_id) = self.peer_room(peer_id).await? {
            let json = serde_json::to_string(&msg).unwrap_or_default();
            self.room_manager.store_message(&room_id, json).await;
            self.maybe_publish_to_cluster(&room_id, &msg).await;
        }

        self.forward_to_peer(target, msg).await
    }

    #[tracing::instrument(skip(self, msg), fields(%target))]
    async fn forward_to_peer(&self, target: PeerId, msg: ServerMessage) -> Result<()> {
        let peers = self.peers.read().await;
        let handle = peers
            .get(&target)
            .ok_or_else(|| SignalingError::PeerNotFound(target.clone()))?;
        handle
            .tx
            .send(msg)
            .map_err(|_| SignalingError::SendError)?;
        Ok(())
    }

    async fn is_subscribed(&self, recipient: &PeerId, sender: &PeerId) -> bool {
        let subs = self.subscriptions.read().await;
        subs.get(recipient).map(|s| s.contains(sender)).unwrap_or(true)
    }

    pub async fn all_rooms(&self) -> Vec<(RoomId, Vec<PeerId>)> {
        self.room_manager.all_rooms().await
    }

    pub async fn room_peers(&self, room: &RoomId) -> Vec<PeerId> {
        self.room_manager.peers_in_room(room).await
    }

    pub async fn send_to_peer(&self, peer_id: &PeerId, msg: ServerMessage) {
        if let Some(handle) = self.peers.read().await.get(peer_id) {
            let _ = handle.tx.send(msg);
        }
    }

    pub async fn kick_peer(&self, peer_id: &PeerId) {
        if let Some(handle) = self.peers.read().await.get(peer_id) {
            let _ = handle.tx.send(ServerMessage::Kick {
                reason: "kicked by admin".to_string(),
            });
        }
    }

    pub async fn lock_room(&self, room: &RoomId) {
        self.room_manager.lock_room(room).await;
    }

    pub async fn unlock_room(&self, room: &RoomId) {
        self.room_manager.unlock_room(room).await;
    }

    pub async fn is_room_locked(&self, room: &RoomId) -> bool {
        self.room_manager.is_locked(room).await
    }

    pub async fn room_size(&self, room: &RoomId) -> usize {
        self.room_manager.room_size(room).await
    }

    pub async fn room_lobby_enabled(&self, room: &RoomId) -> bool {
        self.room_manager.is_lobby(room).await
    }

    pub async fn waiting_peers(&self, room: &RoomId) -> Vec<PeerId> {
        self.room_manager.waiting_in_room(room).await
    }

    pub async fn room_history(&self, room: &RoomId) -> Vec<String> {
        self.room_manager.room_history(room).await
    }

    pub async fn set_room_metadata(&self, room: &RoomId, data: String) {
        self.room_manager.set_metadata(room, data).await;
    }

    pub async fn get_room_metadata(&self, room: &RoomId) -> Option<String> {
        self.room_manager.get_metadata(room).await
    }

    pub async fn clear_room_metadata(&self, room: &RoomId) {
        self.room_manager.clear_metadata(room).await;
    }

    pub async fn peer_role(&self, room: &RoomId, peer: &PeerId) -> Option<crate::room::PeerRole> {
        self.room_manager.get_peer_role(room, peer).await
    }

    pub async fn is_moderator(&self, room: &RoomId, peer: &PeerId) -> bool {
        self.room_manager.is_moderator(room, peer).await
    }

    pub async fn cleanup_idle_rooms(&self, max_idle_secs: u64) -> Vec<RoomId> {
        self.room_manager.cleanup_idle_rooms(max_idle_secs).await
    }

    pub async fn shutdown_room(&self, room_id: &RoomId) {
        let peers = self.room_manager.peers_in_room(room_id).await;
        for peer in peers {
            self.room_manager.leave(&peer).await;
            if let Some(handle) = self.peers.read().await.get(&peer) {
                let _ = handle.tx.send(ServerMessage::Error {
                    message: "room closed: idle timeout".to_string(),
                });
            }
        }
    }

    fn role_string(role: crate::room::PeerRole) -> String {
        use crate::room::PeerRole;
        match role {
            PeerRole::Moderator => "moderator".to_string(),
            PeerRole::Participant => "participant".to_string(),
        }
    }

    async fn require_moderator(&self, room: &RoomId, peer: &PeerId, tx: &tokio::sync::mpsc::UnboundedSender<ServerMessage>) -> bool {
        if !self.is_moderator(room, peer).await {
            let _ = tx.send(ServerMessage::Error { message: "moderator only".to_string() });
            false
        } else {
            true
        }
    }

    async fn delayed_cleanup_peer(&self, peer_id: &PeerId, grace_secs: usize) {
        if let Some(room_id) = self.peer_room_opt(peer_id).await {
            let token = {
                let peers = self.peers.read().await;
                if let Some(handle) = peers.get(peer_id) {
                    handle.session_token.clone()
                } else {
                    String::new()
                }
            };

            {
                let mut sessions = self.disconnected_sessions.write().await;
                sessions.insert(
                    peer_id.clone(),
                    DisconnectedSession {
                        room: room_id.clone(),
                        session_token: token,
                    },
                );
            }

            // Remove the peer handle but keep them in the room manager
            {
                let mut peers = self.peers.write().await;
                peers.remove(peer_id);
            }

            let peer_id = peer_id.clone();
            let server = self.clone();
            let room_id_for_task = room_id.clone();
            tokio::spawn(async move {
                tokio::time::sleep(tokio::time::Duration::from_secs(grace_secs as u64)).await;
                server.finalize_cleanup(&peer_id, &room_id_for_task).await;
            });
        } else {
            // Not in a room; immediate cleanup
            let mut peers = self.peers.write().await;
            peers.remove(peer_id);
        }
    }

    async fn notify_peer_left(&self, peer_id: &PeerId, room: Option<RoomId>) {
        if let Some(room_id) = room {
            let room_peers = self.room_manager.peers_in_room(&room_id).await;
            let is_empty = room_peers.is_empty();
            if is_empty {
                self.metrics.room_destroyed();
            }
            let guard = self.webhook.read().await;
            if let Some(ref wh) = *guard {
                wh.peer_left(&room_id, peer_id).await;
                if is_empty {
                    wh.room_destroyed(&room_id).await;
                }
            }
            self.plugins().on_peer_leave(&room_id, peer_id).await;
            let peers = self.peers.read().await;
            for other in room_peers {
                if let Some(handle) = peers.get(&other) {
                    let _ = handle
                        .tx
                        .send(ServerMessage::PeerLeft {
                            peer_id: peer_id.clone(),
                        });
                }
            }
        }
        {
            let mut subs = self.subscriptions.write().await;
            subs.remove(peer_id);
            for (_, set) in subs.iter_mut() {
                set.remove(peer_id);
            }
        }
    }

    async fn finalize_cleanup(&self, peer_id: &PeerId, _room: &RoomId) {
        // Check if reconnect happened (session removed means reconnect succeeded)
        {
            let sessions = self.disconnected_sessions.read().await;
            if !sessions.contains_key(peer_id) {
                return;
            }
        }

        {
            let mut sessions = self.disconnected_sessions.write().await;
            sessions.remove(peer_id);
        }

        let room = self.room_manager.leave(peer_id).await;
        if room.is_none() {
            self.room_manager.leave_waiting(peer_id).await;
        }
        self.notify_peer_left(peer_id, room).await;
    }

    async fn cleanup_peer(&self, peer_id: &PeerId) {
        let mut peers = self.peers.write().await;
        let room = self.room_manager.remove_peer(peer_id).await;
        peers.remove(peer_id);
        drop(peers);

        if room.is_none() {
            self.room_manager.leave_waiting(peer_id).await;
        }

        self.notify_peer_left(peer_id, room).await;
    }
}

impl Clone for SignalingServer {
    fn clone(&self) -> Self {
        Self {
            room_manager: self.room_manager.clone(),
            peers: self.peers.clone(),
            metrics: self.metrics.clone(),
            rate_limiter: self.rate_limiter.clone(),
            connection_rate_limiter: std::sync::RwLock::new(self.connection_rate_limiter.read().unwrap().clone()),
            auth: self.auth.clone(),
            max_room_size: std::sync::atomic::AtomicUsize::new(self.max_room_size.load(std::sync::atomic::Ordering::Relaxed)),
            max_message_size: std::sync::atomic::AtomicUsize::new(self.max_message_size.load(std::sync::atomic::Ordering::Relaxed)),
            ping_interval_secs: std::sync::atomic::AtomicUsize::new(self.ping_interval_secs.load(std::sync::atomic::Ordering::Relaxed)),
            session_grace_period_secs: std::sync::atomic::AtomicUsize::new(self.session_grace_period_secs.load(std::sync::atomic::Ordering::Relaxed)),
            room_idle_timeout_secs: std::sync::atomic::AtomicUsize::new(self.room_idle_timeout_secs.load(std::sync::atomic::Ordering::Relaxed)),
            disconnected_sessions: self.disconnected_sessions.clone(),
            subscriptions: self.subscriptions.clone(),
            cluster_publisher: tokio::sync::RwLock::new(None),
            webhook: tokio::sync::RwLock::new(None),
            plugin_registry: std::sync::RwLock::new(self.plugin_registry.read().unwrap().clone()),
            ice_servers: std::sync::RwLock::new(self.ice_servers.read().unwrap().clone()),
        }
    }
}
