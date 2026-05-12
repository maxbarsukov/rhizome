//! `WatchHub` - bounded broadcast channel per prefix + ring buffer
//! for `since_index` replay.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::{broadcast, RwLock};

#[derive(Clone, Debug)]
pub struct WatchEvent {
    pub key: String,
    pub value: Option<Vec<u8>>,
    pub mod_index: u64,
    pub kind: WatchKind,
    /// Wall-clock timestamp (ms) stamped by `WatchHub::publish`.
    /// Subscribers compute `now - published_at_ms` to feed
    /// `rhizome_metastore_watch_lag_ms_max`. Constructors leave this
    /// as `0`; `publish` overwrites it before broadcasting.
    pub published_at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatchKind {
    Upsert,
    Delete,
    Expire,
}

const RING_CAPACITY: usize = 4_096;
const CHANNEL_CAPACITY: usize = 1_024;

pub struct WatchHub {
    pub(crate) ring: Arc<RwLock<VecDeque<WatchEvent>>>,
    pub(crate) tx: broadcast::Sender<WatchEvent>,
}

impl Default for WatchHub {
    fn default() -> Self {
        let (tx, _rx) = broadcast::channel(CHANNEL_CAPACITY);
        Self {
            ring: Arc::new(RwLock::new(VecDeque::with_capacity(RING_CAPACITY))),
            tx,
        }
    }
}

impl WatchHub {
    #[must_use]
    pub fn subscribe(&self) -> broadcast::Receiver<WatchEvent> {
        self.tx.subscribe()
    }

    pub async fn history_since(&self, since_index: u64) -> Vec<WatchEvent> {
        let ring = self.ring.read().await;
        ring.iter()
            .filter(|e| e.mod_index >= since_index)
            .cloned()
            .collect()
    }

    /// Clone the hub so that background tasks spawned from sync
    /// context (e.g., `sweep_expired`) can hold their own Arc-backed
    /// handle to the same broadcast channel + ring buffer.
    pub(crate) fn clone_hub(&self) -> WatchHub {
        WatchHub {
            ring: Arc::clone(&self.ring),
            tx: self.tx.clone(),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn publish(&self, mut event: WatchEvent) {
        event.published_at_ms = now_ms();
        {
            let mut ring = self.ring.write().await;
            if ring.len() == RING_CAPACITY {
                ring.pop_front();
            }
            ring.push_back(event.clone());
        }
        let _ = self.tx.send(event);
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
