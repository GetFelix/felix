//! Counts and logs the writes this broker refused for a storage quota or a
//! low disk.

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use felix_broker::StorageLimit;
use parking_lot::Mutex;

use super::tenants;

/// Requests refused for lack of storage, by `tenant_id` and `scope`:
/// `tenant`, `namespace` or `disk`.
const REFUSED_TOTAL: &str = "felix_tenant_storage_refused_total";
/// A tenant that keeps publishing is refused at its publish rate, so it is
/// logged once and then at most this often.
const LOG_EVERY: Duration = Duration::from_secs(60);

/// Count a refusal of `tenant`'s request, and log it when it is due.
pub(crate) fn record(tenant: &str, limit: StorageLimit) {
    static LOGGED: OnceLock<Mutex<Logged>> = OnceLock::new();

    metrics::counter!(
        REFUSED_TOTAL,
        "tenant_id" => tenants::label(tenant),
        "scope" => limit.as_str()
    )
    .increment(1);
    let logged = LOGGED.get_or_init(Mutex::default);
    if logged.lock().due(tenant, Instant::now()) {
        tracing::warn!(tenant_id = %tenant, scope = limit.as_str(), "refusing new data: {limit}");
    }
}

/// When each tenant was last logged, for the last [`LOG_EVERY`].
#[derive(Default)]
struct Logged {
    at: HashMap<String, Instant>,
    pruned: Option<Instant>,
}

impl Logged {
    fn due(&mut self, tenant: &str, now: Instant) -> bool {
        let recent = |at: &Instant| now.saturating_duration_since(*at) < LOG_EVERY;
        if self.at.get(tenant).is_some_and(recent) {
            return false;
        }
        // At most once a period, so many tenants do not make each refusal
        // walk the map.
        if !self.pruned.as_ref().is_some_and(recent) {
            self.at.retain(|_, at| recent(at));
            self.pruned = Some(now);
        }
        self.at.insert(tenant.to_owned(), now);
        true
    }
}

#[cfg(test)]
mod tests;
