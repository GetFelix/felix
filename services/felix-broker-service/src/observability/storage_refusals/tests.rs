use super::*;

#[test]
fn a_tenant_is_logged_at_once_and_then_once_a_minute() {
    let mut logged = Logged::default();
    let start = Instant::now();
    assert!(logged.due("a", start));
    assert!(!logged.due("a", start + LOG_EVERY / 2));
    assert!(logged.due("b", start + LOG_EVERY / 2), "each has its own");
    assert!(logged.due("a", start + LOG_EVERY));
}

#[test]
fn a_tenant_that_stopped_is_forgotten() {
    let mut logged = Logged::default();
    let start = Instant::now();
    for tenant in 0..100 {
        logged.due(&tenant.to_string(), start);
    }
    logged.due("later", start + LOG_EVERY);
    assert_eq!(logged.at.len(), 1);
}
