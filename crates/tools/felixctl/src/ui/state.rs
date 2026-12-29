//! Shared state for `felixctl ui`: lazy broker connection, control-plane API
//! client, SSE concurrency budget, and the live activity ring buffer.
//!
//! Credentials live inside [`Settings`] and never leave this process.

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use felix_client::Client;
use serde::Serialize;
use tokio::sync::{RwLock, Semaphore};

use crate::context::Settings;
use crate::controlplane::Api;
use crate::error::{Exit, fail};

/// Maximum console activity rows kept in memory for the bottom activity strip.
const MAX_ACTIVITY: usize = 200;

/// Maximum concurrent live SSE streams (stream tails and cache watches).
pub(super) const MAX_LIVE_STREAMS: usize = 16;

/// One action recorded by the console for the bottom activity strip.
#[derive(Debug, Clone, Serialize)]
pub(super) struct ActivityEntry {
    pub(super) id: u64,
    pub(super) timestamp_ms: u64,
    pub(super) action: String,
    pub(super) target: String,
    pub(super) outcome: String,
    pub(super) detail: String,
}

/// Bounded newest-first log of actions taken through the UI.
#[derive(Debug, Default)]
pub(super) struct ActivityLog {
    next_id: u64,
    entries: VecDeque<ActivityEntry>,
}

impl ActivityLog {
    pub(super) fn push(&mut self, action: &str, target: &str, outcome: &str, detail: &str) {
        self.next_id += 1;
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
        self.entries.push_front(ActivityEntry {
            id: self.next_id,
            timestamp_ms,
            action: action.to_string(),
            target: target.to_string(),
            outcome: outcome.to_string(),
            detail: detail.to_string(),
        });
        while self.entries.len() > MAX_ACTIVITY {
            self.entries.pop_back();
        }
    }

    pub(super) fn list(&self) -> Vec<ActivityEntry> {
        self.entries.iter().cloned().collect()
    }
}

/// State shared across every HTTP and SSE handler.
pub(super) struct AppState {
    pub(super) settings: Settings,
    pub(super) bind_addr: SocketAddr,
    pub(super) allow_remote: bool,
    broker: RwLock<Option<Arc<Client>>>,
    controlplane: Option<Api>,
    pub(super) sse_slots: Arc<Semaphore>,
    activity: Mutex<ActivityLog>,
}

impl AppState {
    pub(super) fn new(
        settings: Settings,
        bind_addr: SocketAddr,
        allow_remote: bool,
    ) -> anyhow::Result<Self> {
        let controlplane = if settings.controlplane_url.is_some() {
            Some(Api::new(&settings)?)
        } else {
            None
        };
        Ok(Self {
            settings,
            bind_addr,
            allow_remote,
            broker: RwLock::new(None),
            controlplane,
            sse_slots: Arc::new(Semaphore::new(MAX_LIVE_STREAMS)),
            activity: Mutex::new(ActivityLog::default()),
        })
    }

    /// The shared cluster client, connected lazily on first use.
    pub(super) async fn broker(&self) -> anyhow::Result<Arc<Client>> {
        if let Some(client) = self.broker.read().await.clone() {
            return Ok(client);
        }
        let mut guard = self.broker.write().await;
        if let Some(client) = guard.clone() {
            return Ok(client);
        }
        let seeds = crate::connect::seeds(self.settings.brokers()?)?;
        let mut config = crate::connect::client_config(&self.settings)?;
        config.publishers = true;
        config.timestamps = true;
        config.record_headers = true;
        let server_name = crate::connect::server_name(&self.settings);
        let client = Arc::new(
            Client::connect_seeds(
                &seeds,
                &server_name,
                config,
                felix_client::ReconnectPolicy::default(),
            )
            .await?,
        );
        *guard = Some(Arc::clone(&client));
        Ok(client)
    }

    /// Whether a broker connection has already been established.
    pub(super) async fn broker_connected(&self) -> bool {
        self.broker.read().await.is_some()
    }

    /// The control-plane HTTP client, or a usage error if none is configured.
    pub(super) fn controlplane(&self) -> anyhow::Result<&Api> {
        self.controlplane.as_ref().ok_or_else(|| {
            fail(
                Exit::Usage,
                "no control-plane URL is configured in this context",
            )
        })
    }

    pub(super) fn has_controlplane(&self) -> bool {
        self.controlplane.is_some()
    }

    pub(super) fn tenant(&self) -> anyhow::Result<&str> {
        self.settings.tenant()
    }

    pub(super) fn record_activity(&self, action: &str, target: &str, outcome: &str, detail: &str) {
        if let Ok(mut log) = self.activity.lock() {
            log.push(action, target, outcome, detail);
        }
    }

    pub(super) fn activities(&self) -> Vec<ActivityEntry> {
        self.activity
            .lock()
            .map(|log| log.list())
            .unwrap_or_default()
    }
}
