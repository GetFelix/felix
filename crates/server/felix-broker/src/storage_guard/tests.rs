use std::sync::Arc;

use parking_lot::Mutex;

use super::*;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

fn limit_of(refused: Result<()>) -> StorageLimit {
    match refused {
        Err(BrokerError::StorageRefused { limit }) => limit,
        other => panic!("expected a storage refusal, got {other:?}"),
    }
}

#[test]
fn a_guard_told_nothing_refuses_nothing() {
    let guard = StorageGuard::default();
    guard.admit_write("t").expect("write");
    for request in [GroupRequest::Reposition, GroupRequest::Consume] {
        guard.admit_group("t", "ns", request).expect("group");
    }
    guard.wrote_group_bytes("t", "ns", || {
        panic!("nothing is full, so nothing is metered")
    });
}

#[test]
fn a_low_disk_refuses_data_and_seeks_but_not_polls() {
    let guard = StorageGuard::default();
    guard.set_disk_room(DiskRoom::Low);
    assert_eq!(limit_of(guard.admit_write("t")), StorageLimit::Disk);
    assert_eq!(
        limit_of(guard.admit_group("t", "ns", GroupRequest::Reposition)),
        StorageLimit::Disk
    );
    guard
        .admit_group("t", "ns", GroupRequest::Consume)
        .expect("a poll passes while half of the reserve is left");

    guard.set_disk_room(DiskRoom::HalfGone);
    assert_eq!(
        limit_of(guard.admit_group("t", "ns", GroupRequest::Consume)),
        StorageLimit::Disk
    );

    guard.set_disk_room(DiskRoom::Enough);
    guard.admit_write("t").expect("the guard lifted");
}

#[test]
fn a_tenant_is_full_within_a_margin_and_stops_two_below_on_a_new_total() {
    let guard = StorageGuard::default();
    // One sixteenth of 160 MiB is 10 MiB.
    let limit = 160 * MIB;
    let seek = || guard.admit_group("t", "ns", GroupRequest::Reposition);

    guard.judge_full("t", None, 150 * MIB - 1, limit, true);
    seek().expect("not full yet");
    guard.judge_full("t", None, 150 * MIB, limit, false);
    assert_eq!(limit_of(seek()), StorageLimit::Tenant);
    guard
        .admit_write("t")
        .expect("full does not refuse a publish");

    guard.judge_full("t", None, 140 * MIB, limit, true);
    assert_eq!(limit_of(seek()), StorageLimit::Tenant);
    guard.judge_full("t", None, 140 * MIB - 1, limit, false);
    assert_eq!(limit_of(seek()), StorageLimit::Tenant);
    guard.judge_full("t", None, 140 * MIB - 1, limit, true);
    seek().expect("a new total cleared it");

    // The margin is at most 64 MiB, whatever the limit.
    guard.judge_full("t", None, 100 * GIB - 64 * MIB - 1, 100 * GIB, false);
    seek().expect("not full yet");
    guard.judge_full("t", None, 100 * GIB - 64 * MIB, 100 * GIB, false);
    assert_eq!(limit_of(seek()), StorageLimit::Tenant);
}

#[test]
fn a_limit_of_zero_is_full_and_does_not_underflow() {
    let guard = StorageGuard::default();
    guard.judge_full("t", None, 0, 0, true);
    assert!(
        guard
            .admit_group("t", "ns", GroupRequest::Reposition)
            .is_err()
    );
}

#[test]
fn a_spent_allowance_refuses_polls_until_a_purge_gives_some_back() {
    let guard = StorageGuard::default();
    let limit = 160 * MIB;
    let poll = |tenant: &str| guard.admit_group(tenant, "ns", GroupRequest::Consume);

    guard.wrote_group_bytes("t", "ns", || 100 * MIB);
    guard.judge_full("t", None, limit, limit, true);
    poll("t").expect("bytes from before it was full do not count");

    guard.wrote_group_bytes("t", "ns", || 10 * MIB - 1);
    poll("t").expect("a byte of the allowance is left");
    guard.wrote_group_bytes("t", "ns", || 1);
    assert_eq!(limit_of(poll("t")), StorageLimit::Tenant);
    poll("other").expect("each tenant has its own");

    // Still full: the meter carries on.
    guard.judge_full("t", None, limit, limit, true);
    assert_eq!(limit_of(poll("t")), StorageLimit::Tenant);

    guard.freed_bytes("t", "ns", MIB);
    poll("t").expect("a purge gave some back");
    guard.freed_bytes("t", "ns", u64::MAX);
    guard.wrote_group_bytes("t", "ns", || 10 * MIB);
    assert_eq!(limit_of(poll("t")), StorageLimit::Tenant);

    guard.not_full("t", None);
    guard.judge_full("t", None, limit, limit, true);
    poll("t").expect("the meter was cleared with the state");
}

#[test]
fn the_allowance_is_between_a_mebibyte_and_a_gibibyte() {
    assert_eq!(group_allowance(0), MIB);
    assert_eq!(group_allowance(160 * MIB), 10 * MIB);
    assert_eq!(group_allowance(u64::MAX), GIB);
}

#[test]
fn a_full_namespace_leaves_the_tenants_others_alone() {
    let guard = StorageGuard::default();
    let limit = 16 * MIB;
    guard.judge_full("t", Some("a"), limit, limit, true);
    let ask = |namespace, request| guard.admit_group("t", namespace, request);
    assert_eq!(
        limit_of(ask("a", GroupRequest::Reposition)),
        StorageLimit::Namespace
    );
    ask("b", GroupRequest::Reposition).expect("the other namespace has room");

    guard.wrote_group_bytes("t", "a", || MIB);
    assert_eq!(
        limit_of(ask("a", GroupRequest::Consume)),
        StorageLimit::Namespace
    );

    // The tenant's own state does not go with a namespace's.
    guard.judge_full("t", None, limit, limit, true);
    guard.not_full("t", Some("a"));
    assert_eq!(
        limit_of(ask("a", GroupRequest::Reposition)),
        StorageLimit::Tenant
    );
}

#[test]
fn every_refusal_is_observed_with_its_tenant_and_limit() {
    let guard = StorageGuard::default();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&seen);
    guard.observe_refusals(move |tenant, limit| observed.lock().push((tenant.to_owned(), limit)));
    guard.admit_write("t").expect("room");
    guard.set_disk_room(DiskRoom::Low);
    let _ = guard.admit_write("t");
    guard.judge_full("u", None, MIB, MIB, true);
    let _ = guard.admit_group("u", "ns", GroupRequest::Reposition);
    assert_eq!(
        *seen.lock(),
        [
            ("t".to_owned(), StorageLimit::Disk),
            ("u".to_owned(), StorageLimit::Tenant)
        ]
    );
}

#[test]
fn peer_low_disk_majority_rule_and_expiry() {
    use std::time::{Duration, Instant};

    let guard = StorageGuard::default();
    let members = vec![
        "broker-a".to_string(),
        "broker-b".to_string(),
        "broker-c".to_string(),
    ];
    let t0 = Instant::now();

    // 1 of 3 members (follower b) low -> 2 of 3 not low (majority) -> admitted.
    guard.set_low_disk_peers(["broker-b".to_string()], t0);
    assert!(!guard.peer_disk_low_for(&members, Some("broker-a"), t0));
    guard
        .admit_write_for_members("t1", &members, Some("broker-a"))
        .expect("one low follower of three still leaves a majority");

    // 2 of 3 members (followers b and c) low -> only leader not low (< majority) -> refused.
    guard.set_low_disk_peers(["broker-b".to_string(), "broker-c".to_string()], t0);
    assert!(guard.peer_disk_low_for(&members, Some("broker-a"), t0));
    assert_eq!(
        limit_of(guard.admit_write_for_members("t1", &members, Some("broker-a"))),
        StorageLimit::Disk
    );

    // After 30s without a fresh answer, other nodes are forgotten -> relies on own disk alone.
    assert!(!guard.peer_disk_low_for(
        &members,
        Some("broker-a"),
        t0 + PEER_LOW_DISK_EXPIRY + Duration::from_secs(1)
    ));

    // Own low disk still refuses regardless of peer answer age.
    guard.set_disk_room(DiskRoom::Low);
    assert_eq!(
        limit_of(guard.admit_write_for_members("t1", &members, Some("broker-a"))),
        StorageLimit::Disk
    );
}
