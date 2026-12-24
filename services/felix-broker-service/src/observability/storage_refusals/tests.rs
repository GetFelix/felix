use std::sync::mpsc;

use super::*;

/// Past what any test here uses.
const MAX: usize = 1000;

#[test]
fn a_tenant_is_logged_at_once_and_then_once_a_minute() {
    let refusals = Refusals::default();
    let labels = TenantLabels::default();
    let start = refusals.started;
    let refused = |tenant, at| refusals.record_with((&labels, MAX), tenant, StorageLimit::Disk, at);
    assert!(refused("a", start));
    assert!(!refused("a", start + LOG_EVERY / 2));
    assert!(refused("b", start + LOG_EVERY / 2), "each has its own");
    assert!(refused("a", start + LOG_EVERY));
    assert!(!refused("a", start + LOG_EVERY));
}

#[test]
fn a_tenant_that_stopped_is_forgotten() {
    let refusals = Refusals::default();
    // Not the process's own: a hundred tenants would use up every label that
    // other tests count under.
    let labels = TenantLabels::default();
    let start = refusals.started;
    let refused = |tenant: &str, at| {
        refusals.record_with((&labels, MAX), tenant, StorageLimit::Disk, at);
    };
    for tenant in 0..100 {
        refused(&tenant.to_string(), start);
    }
    assert_eq!(refusals.tenants.load().len(), 100);
    refused("later", start + LOG_EVERY);
    assert_eq!(refusals.tenants.load().len(), 1);
}

/// **A tenant refused before is counted while the lock is held.** Read loops
/// refuse at their publishers' rate and must not wait on each other here.
#[test]
fn a_tenant_already_refused_is_counted_without_the_lock() {
    let refusals = Arc::new(Refusals::default());
    let labels = Arc::new(TenantLabels::default());
    refusals.record_with((&labels, MAX), "a", StorageLimit::Disk, Instant::now());

    let held = refusals.adding.lock();
    let (counted, done) = mpsc::channel();
    let other = {
        let (refusals, labels) = (Arc::clone(&refusals), Arc::clone(&labels));
        std::thread::spawn(move || {
            for limit in [
                StorageLimit::Disk,
                StorageLimit::Tenant,
                StorageLimit::Namespace,
            ] {
                refusals.record_with((&labels, MAX), "a", limit, Instant::now());
            }
            let _ = counted.send(());
        })
    };
    let answered = done.recv_timeout(Duration::from_secs(5));
    drop(held);
    other.join().expect("recorder");
    answered.expect("waited for the lock");
}

/// Every refusal is counted under its own scope. One past the label cap counts
/// under the overflow label and in the overflow total, each time.
#[test]
fn every_refusal_is_counted() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let labels = TenantLabels::default();
    metrics::with_local_recorder(&recorder, || {
        let refusals = Refusals::default();
        let refused = |tenant, limit| {
            refusals.record_with((&labels, 1), tenant, limit, Instant::now());
        };
        for _ in 0..3 {
            refused("own", StorageLimit::Disk);
            refused("spill", StorageLimit::Disk);
        }
        refused("own", StorageLimit::Tenant);
    });
    let text = handle.render();
    let mut counted: Vec<&str> = text
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .collect();
    counted.sort_unstable();
    assert_eq!(
        counted,
        [
            format!("{} 3", tenants::OVERFLOW_TOTAL),
            format!("{REFUSED_TOTAL}{{tenant_id=\"_overflow\",scope=\"disk\"}} 3"),
            format!("{REFUSED_TOTAL}{{tenant_id=\"own\",scope=\"disk\"}} 3"),
            format!("{REFUSED_TOTAL}{{tenant_id=\"own\",scope=\"tenant\"}} 1"),
        ]
    );
}
