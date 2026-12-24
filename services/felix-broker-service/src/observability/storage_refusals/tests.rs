use std::sync::mpsc;

use super::*;

#[test]
fn a_tenant_is_logged_at_once_and_then_once_a_minute() {
    let refusals = Refusals::default();
    let start = refusals.started;
    let refused = |tenant, at| refusals.record_at(tenant, StorageLimit::Disk, at);
    assert!(refused("a", start));
    assert!(!refused("a", start + LOG_EVERY / 2));
    assert!(refused("b", start + LOG_EVERY / 2), "each has its own");
    assert!(refused("a", start + LOG_EVERY));
    assert!(!refused("a", start + LOG_EVERY));
}

#[test]
fn a_tenant_that_stopped_is_forgotten() {
    let refusals = Refusals::default();
    let start = refusals.started;
    for tenant in 0..100 {
        refusals.record_at(&tenant.to_string(), StorageLimit::Disk, start);
    }
    assert_eq!(refusals.tenants.load().len(), 100);
    refusals.record_at("later", StorageLimit::Disk, start + LOG_EVERY);
    assert_eq!(refusals.tenants.load().len(), 1);
}

/// **A tenant refused before is counted while the lock is held.** Read loops
/// refuse at their publishers' rate and must not wait on each other here.
#[test]
fn a_tenant_already_refused_is_counted_without_the_lock() {
    let refusals = Arc::new(Refusals::default());
    refusals.record("a", StorageLimit::Disk);

    let held = refusals.adding.lock();
    let (counted, done) = mpsc::channel();
    let other = {
        let refusals = Arc::clone(&refusals);
        std::thread::spawn(move || {
            for limit in [
                StorageLimit::Disk,
                StorageLimit::Tenant,
                StorageLimit::Namespace,
            ] {
                refusals.record("a", limit);
            }
            let _ = counted.send(());
        })
    };
    let answered = done.recv_timeout(Duration::from_secs(5));
    drop(held);
    other.join().expect("recorder");
    answered.expect("waited for the lock");
}

/// Every refusal is counted under its own scope, and a cached tenant past the
/// label cap still counts in the overflow total.
#[test]
fn every_refusal_is_counted() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        let refusals = Refusals::default();
        for _ in 0..3 {
            refusals.record("counted-tenant", StorageLimit::Disk);
        }
        refusals.record("counted-tenant", StorageLimit::Tenant);
    });
    let text = handle.render();
    let total = |scope: &str| {
        text.lines()
            .find(|line| line.starts_with(REFUSED_TOTAL) && line.contains(scope))
            .and_then(|line| line.rsplit(' ').next())
            .map(str::to_owned)
    };
    assert_eq!(total("disk").as_deref(), Some("3"), "{text}");
    assert_eq!(total("scope=\"tenant\"").as_deref(), Some("1"), "{text}");
    assert_eq!(total("namespace"), None, "{text}");
    // Labels are shared by the whole process, so another test may have used
    // them up: each refusal then counts here too.
    if text.contains(tenants::OVERFLOW_LABEL) {
        let overflow = format!("{} 4", tenants::OVERFLOW_TOTAL);
        assert!(text.contains(&overflow), "{text}");
    }
}
