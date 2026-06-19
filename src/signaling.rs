use crate::auth::RoomAuth;
use crate::error::{Result, SignalingError};
use crate::message::{ClientMessage, ServerMessage};
use crate::metrics::Metrics;
use crate::rate_limiter::RateLimiter;
use crate::room::{PeerId, RoomId, RoomManager};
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
}

pub struct SignalingServer {
    room_manager: Arc<RoomManager>,
    peers: Arc<tokio::sync::RwLock<std::collections::HashMap<PeerId, PeerHandle>>>,
    metrics: Arc<Metrics>,
    rate_limiter: Arc<RateLimiter>,
    auth: Arc<RoomAuth>,
}

impl SignalingServer {
    pub fn new() -> Self {
        Self {
            room_manager: Arc::new(RoomManager::new()),
            peers: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
            metrics: Arc::new(Metrics::new()),
            rate_limiter: Arc::new(RateLimiter::new()),
            auth: Arc::new(RoomAuth::new()),
        }
    }

    pub fn metrics(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    pub fn auth(&self) -> Arc<RoomAuth> {
        self.auth.clone()
    }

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
                },
            );
        }

        let result = self.run_peer_loop(peer_id.clone(), ws_stream, rx, tx).await;
        if let Err(e) = result {
            warn!("Peer {} loop ended: {}", peer_id, e);
        }

        // Cleanup
        self.cleanup_peer(&peer_id).await;
        self.rate_limiter.remove_peer(&peer_id).await;
        self.metrics.peer_disconnected();
        info!("Peer disconnected: {}", peer_id);
    }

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

        loop {
            tokio::select! {
                msg = read.next() => {
                    match msg {
                        Some(Ok(Message::Text(text))) => {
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
                            return Err(SignalingError::WebSocket(e));
                        }
                        None => break,
                    }
                }
                msg = rx.recv() => {
                    match msg {
                        Some(server_msg) => {
                            let json = serde_json::to_string(&server_msg)?;
                            self.metrics.message_sent();
                            if let Err(e) = write.send(Message::Text(json.into())).await {
                                return Err(SignalingError::WebSocket(e));
                            }
                        }
                        None => break,
                    }
                }
            }
        }

        Ok(())
    }

    async fn handle_client_message(
        &self,
        peer_id: &PeerId,
        tx: &UnboundedSender<ServerMessage>,
        text: &str,
    ) -> Result<()> {
        let msg: ClientMessage = serde_json::from_str(text)?;

        match msg {
            ClientMessage::Join { room, password } => {
                // Set password if room is new and password is provided
                let is_new = !self.auth.room_has_password(&room).await;
                if is_new && password.is_some() {
                    self.auth.set_password(room.clone(), password.clone().unwrap()).await;
                }

                if !self.auth.is_authorized(&room, password.as_deref()).await {
                    let _ = tx.send(ServerMessage::Error {
                        message: "unauthorized: incorrect room password".to_string(),
                    });
                    return Ok(());
                }

                let existing = self.room_manager.join(peer_id.clone(), room.clone()).await;
                if is_new {
                    self.metrics.room_created();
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
                            });
                    }
                }

                // Send joined confirmation
                let _ = tx.send(ServerMessage::Joined {
                    peer_id: peer_id.clone(),
                    room: room.clone(),
                    peers: existing,
                });

                // Replay message history for late joiner
                let history = self.room_manager.room_history(&room).await;
                if !history.is_empty() {
                    let _ = tx.send(ServerMessage::History { messages: history });
                }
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
        }

        Ok(())
    }

    async fn store_and_forward(&self, peer_id: &PeerId, target: PeerId, msg: ServerMessage) -> Result<()> {
        let room = {
            let peers = self.peers.read().await;
            let handle = peers.get(peer_id).ok_or_else(|| SignalingError::PeerNotFound(peer_id.clone()))?;
            handle.room.clone()
        };

        if let Some(room_id) = room {
            let json = serde_json::to_string(&msg).unwrap_or_default();
            self.room_manager.store_message(&room_id, json).await;
        }

        self.forward_to_peer(target, msg).await
    }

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

    async fn cleanup_peer(&self, peer_id: &PeerId) {
        let mut peers = self.peers.write().await;
        let room = self.room_manager.remove_peer(peer_id).await;
        peers.remove(peer_id);
        drop(peers);

        if let Some(room) = room {
            let room_peers = self.room_manager.peers_in_room(&room).await;
            if room_peers.is_empty() {
                self.metrics.room_destroyed();
            }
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
    }
}
