use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug, Default)]
pub struct Metrics {
    peers_connected: AtomicUsize,
    rooms_active: AtomicUsize,
    messages_received: AtomicUsize,
    messages_sent: AtomicUsize,
    rate_limited: AtomicUsize,
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn peer_connected(&self) {
        self.peers_connected.fetch_add(1, Ordering::Relaxed);
    }

    pub fn peer_disconnected(&self) {
        self.peers_connected.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn room_created(&self) {
        self.rooms_active.fetch_add(1, Ordering::Relaxed);
    }

    pub fn room_destroyed(&self) {
        self.rooms_active.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn message_received(&self) {
        self.messages_received.fetch_add(1, Ordering::Relaxed);
    }

    pub fn message_sent(&self) {
        self.messages_sent.fetch_add(1, Ordering::Relaxed);
    }

    pub fn rate_limited(&self) {
        self.rate_limited.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            peers_connected: self.peers_connected.load(Ordering::Relaxed),
            rooms_active: self.rooms_active.load(Ordering::Relaxed),
            messages_received: self.messages_received.load(Ordering::Relaxed),
            messages_sent: self.messages_sent.load(Ordering::Relaxed),
            rate_limited: self.rate_limited.load(Ordering::Relaxed),
        }
    }

    pub fn to_prometheus(&self) -> String {
        let snap = self.snapshot();
        format!(
            "# HELP meeting_peers_connected Number of currently connected peers\n\
             # TYPE meeting_peers_connected gauge\n\
             meeting_peers_connected {}\n\
             # HELP meeting_rooms_active Number of active rooms\n\
             # TYPE meeting_rooms_active gauge\n\
             meeting_rooms_active {}\n\
             # HELP meeting_messages_received_total Total messages received\n\
             # TYPE meeting_messages_received_total counter\n\
             meeting_messages_received_total {}\n\
             # HELP meeting_messages_sent_total Total messages sent\n\
             # TYPE meeting_messages_sent_total counter\n\
             meeting_messages_sent_total {}\n\
             # HELP meeting_rate_limited_total Total rate-limited messages\n\
             # TYPE meeting_rate_limited_total counter\n\
             meeting_rate_limited_total {}\n",
            snap.peers_connected,
            snap.rooms_active,
            snap.messages_received,
            snap.messages_sent,
            snap.rate_limited,
        )
    }
}

#[derive(Debug, serde::Serialize)]
pub struct MetricsSnapshot {
    pub peers_connected: usize,
    pub rooms_active: usize,
    pub messages_received: usize,
    pub messages_sent: usize,
    pub rate_limited: usize,
}
