//! Counts and logs the writes this broker refused for a storage quota or a
//! low disk.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use felix_broker::StorageLimit;
use metrics::Counter;
use parking_lot::Mutex;

use super::tenants::{self, TenantLabels};

/// Requests refused for lack of storage, by `tenant_id` and `scope`:
/// `tenant`, `namespace` or `disk`.
const REFUSED_TOTAL: &str = "felix_tenant_storage_refused_total";
/// A tenant that keeps publishing is refused at its publish rate, so it is
/// logged once and then at most this often.
const LOG_EVERY: Duration = Duration::from_secs(60);

/// The tenants refused in the last [`LOG_EVERY`] or so.
///
/// A tenant already here is counted without a lock. Publishers that wait for
/// no answer are refused at their full rate, on many read loops at once.
pub(crate) struct Refusals {
    started: Instant,
    tenants: ArcSwap<HashMap<Arc<str>, Arc<Refused>>>,
    /// Held to replace `tenants`.
    adding: Mutex<()>,
}

struct Refused {
    /// By [`StorageLimit`]. Made at the first refusal, so a scope that refused
    /// nothing has no series.
    counters: [OnceLock<Counters>; 3],
    /// When it was last logged, in milliseconds since [`Refusals::started`].
    logged: AtomicU64,
}

struct Counters {
    refused: Counter,
    /// `felix_tenant_metrics_overflow_total`, for a tenant with no label of
    /// its own.
    overflow: Option<Counter>,
}

impl Default for Refusals {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            tenants: ArcSwap::default(),
            adding: Mutex::new(()),
        }
    }
}

impl Refusals {
    /// Count a refusal of `tenant`'s request, and log it when it is due.
    pub(crate) fn record(&self, tenant: &str, limit: StorageLimit) {
        let labels = (tenants::labels(), tenants::max_tenants());
        if self.record_with(labels, tenant, limit, Instant::now()) {
            tracing::warn!(tenant_id = %tenant, scope = limit.as_str(), "refusing new data: {limit}");
        }
    }

    /// Count one refusal under `labels` and their cap. Returns whether to log
    /// it.
    fn record_with(
        &self,
        labels: (&TenantLabels, usize),
        tenant: &str,
        limit: StorageLimit,
        now: Instant,
    ) -> bool {
        let now = millis(now.saturating_duration_since(self.started));
        if let Some(refused) = self.tenants.load().get(tenant) {
            refused.count(labels, tenant, limit);
            return refused.log_is_due(now);
        }
        self.add(labels, tenant, limit, now)
    }

    fn add(
        &self,
        labels: (&TenantLabels, usize),
        tenant: &str,
        limit: StorageLimit,
        now: u64,
    ) -> bool {
        let _adding = self.adding.lock();
        let tenants = self.tenants.load();
        // Another thread may have added it meanwhile.
        if let Some(refused) = tenants.get(tenant) {
            refused.count(labels, tenant, limit);
            return refused.log_is_due(now);
        }
        let refused = Refused {
            counters: Default::default(),
            logged: AtomicU64::new(now),
        };
        refused.count(labels, tenant, limit);
        // One that is still refused is logged once a period, so an older one
        // has stopped.
        let mut kept: HashMap<_, _> = tenants
            .iter()
            .filter(|(_, refused)| !due(refused.logged.load(Ordering::Relaxed), now))
            .map(|(tenant, refused)| (Arc::clone(tenant), Arc::clone(refused)))
            .collect();
        kept.insert(Arc::from(tenant), Arc::new(refused));
        self.tenants.store(Arc::new(kept));
        true
    }
}

impl Refused {
    fn count(&self, (labels, max): (&TenantLabels, usize), tenant: &str, limit: StorageLimit) {
        let counters = &self.counters[limit as usize];
        if let Some(counters) = counters.get() {
            counters.refused.increment(1);
            if let Some(overflow) = &counters.overflow {
                overflow.increment(1);
            }
            return;
        }
        // Counts in the overflow total itself, when it answers that label.
        let label = labels.label(tenant, max);
        let overflow = (&*label == tenants::OVERFLOW_LABEL)
            .then(|| metrics::counter!(tenants::OVERFLOW_TOTAL));
        let refused = metrics::counter!(
            REFUSED_TOTAL,
            "tenant_id" => label,
            "scope" => limit.as_str()
        );
        refused.increment(1);
        let _ = counters.set(Counters { refused, overflow });
    }

    /// Whether the last log line is [`LOG_EVERY`] old. True for one caller.
    fn log_is_due(&self, now: u64) -> bool {
        let logged = self.logged.load(Ordering::Relaxed);
        due(logged, now)
            && self
                .logged
                .compare_exchange(logged, now, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }
}

fn due(logged: u64, now: u64) -> bool {
    now.saturating_sub(logged) >= millis(LOG_EVERY)
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
