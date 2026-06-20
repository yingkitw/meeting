use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

const WINDOW_SIZE: Duration = Duration::from_secs(1);
const MAX_PER_WINDOW: usize = 100;

#[derive(Debug, Default)]
pub struct RateLimiter {
    buckets: Mutex<HashMap<String, TokenBucket>>,
}

#[derive(Debug)]
struct TokenBucket {
    count: AtomicUsize,
    window_start: Instant,
}

impl RateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn allow(&self, peer_id: &str) -> bool {
        let mut buckets = self.buckets.lock().await;
        let now = Instant::now();

        let bucket = buckets.entry(peer_id.to_string()).or_insert_with(|| TokenBucket {
            count: AtomicUsize::new(0),
            window_start: now,
        });

        if now.duration_since(bucket.window_start) > WINDOW_SIZE {
            bucket.window_start = now;
            bucket.count.store(0, Ordering::Relaxed);
        }

        let count = bucket.count.fetch_add(1, Ordering::Relaxed);
        count < MAX_PER_WINDOW
    }

    pub async fn remove_peer(&self, peer_id: &str) {
        let mut buckets = self.buckets.lock().await;
        buckets.remove(peer_id);
    }
}

/// Tracks connection timestamps per IP to enforce a maximum connection rate.
#[derive(Debug, Default)]
pub struct ConnectionRateLimiter {
    window: Duration,
    max: usize,
    timestamps: Mutex<HashMap<String, Vec<Instant>>>,
}

impl ConnectionRateLimiter {
    pub fn new(window_secs: usize, max: usize) -> Self {
        Self {
            window: Duration::from_secs(window_secs as u64),
            max,
            timestamps: Mutex::new(HashMap::new()),
        }
    }

    pub async fn allow(&self, ip: &str) -> bool {
        if self.max == 0 {
            return true;
        }
        let mut timestamps = self.timestamps.lock().await;
        let now = Instant::now();
        let entries = timestamps.entry(ip.to_string()).or_default();
        // Remove timestamps outside the window
        entries.retain(|t| now.duration_since(*t) <= self.window);
        if entries.len() >= self.max {
            false
        } else {
            entries.push(now);
            true
        }
    }
}
