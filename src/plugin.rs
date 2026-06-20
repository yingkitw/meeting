use crate::error::Result;
use crate::message::{ClientMessage, ServerMessage};
use crate::room::{PeerId, RoomId};
use async_trait::async_trait;
use std::sync::Arc;

/// A plugin hook into the signaling server's event lifecycle.
///
/// Plugins are invoked sequentially by the `PluginRegistry`. A plugin can
/// short-circuit message processing by returning an error from
/// `on_client_message`.
#[async_trait]
pub trait Plugin: Send + Sync {
    fn name(&self) -> &'static str;

    async fn on_connect(&self, _peer_id: &PeerId) {}
    async fn on_disconnect(&self, _peer_id: &PeerId) {}

    /// Called before a client message is processed. Returning an error
    /// prevents the message from being handled by the server.
    async fn on_client_message(&self, _peer_id: &PeerId, _msg: &ClientMessage) -> Result<()> {
        Ok(())
    }

    async fn on_server_message(&self, _peer_id: &PeerId, _msg: &ServerMessage) {}
    async fn on_peer_join(&self, _room: &RoomId, _peer_id: &PeerId) {}
    async fn on_peer_leave(&self, _room: &RoomId, _peer_id: &PeerId) {}
}

/// Registry that holds and dispatches to all registered plugins.
#[derive(Default)]
pub struct PluginRegistry {
    plugins: Vec<Arc<dyn Plugin>>,
}

impl PluginRegistry {
    pub fn new() -> Self {
        Self { plugins: Vec::new() }
    }

    pub fn add(&mut self, plugin: Arc<dyn Plugin>) {
        self.plugins.push(plugin);
    }

    pub async fn on_connect(&self, peer_id: &PeerId) {
        for plugin in &self.plugins {
            plugin.on_connect(peer_id).await;
        }
    }

    pub async fn on_disconnect(&self, peer_id: &PeerId) {
        for plugin in &self.plugins {
            plugin.on_disconnect(peer_id).await;
        }
    }

    pub async fn on_client_message(&self, peer_id: &PeerId, msg: &ClientMessage) -> Result<()> {
        for plugin in &self.plugins {
            plugin.on_client_message(peer_id, msg).await?;
        }
        Ok(())
    }

    pub async fn on_server_message(&self, peer_id: &PeerId, msg: &ServerMessage) {
        for plugin in &self.plugins {
            plugin.on_server_message(peer_id, msg).await;
        }
    }

    pub async fn on_peer_join(&self, room: &RoomId, peer_id: &PeerId) {
        for plugin in &self.plugins {
            plugin.on_peer_join(room, peer_id).await;
        }
    }

    pub async fn on_peer_leave(&self, room: &RoomId, peer_id: &PeerId) {
        for plugin in &self.plugins {
            plugin.on_peer_leave(room, peer_id).await;
        }
    }
}

/// A built-in plugin that logs all events at the `info` level.
pub struct LoggingPlugin;

#[async_trait]
impl Plugin for LoggingPlugin {
    fn name(&self) -> &'static str {
        "logging"
    }

    async fn on_connect(&self, peer_id: &PeerId) {
        tracing::info!(%peer_id, plugin = self.name(), "peer connected");
    }

    async fn on_disconnect(&self, peer_id: &PeerId) {
        tracing::info!(%peer_id, plugin = self.name(), "peer disconnected");
    }

    async fn on_client_message(&self, peer_id: &PeerId, msg: &ClientMessage) -> Result<()> {
        tracing::info!(%peer_id, ?msg, plugin = self.name(), "client message");
        Ok(())
    }

    async fn on_peer_join(&self, room: &RoomId, peer_id: &PeerId) {
        tracing::info!(%room, %peer_id, plugin = self.name(), "peer joined room");
    }

    async fn on_peer_leave(&self, room: &RoomId, peer_id: &PeerId) {
        tracing::info!(%room, %peer_id, plugin = self.name(), "peer left room");
    }
}
