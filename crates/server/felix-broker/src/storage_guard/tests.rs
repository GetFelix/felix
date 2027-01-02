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

#[test]
fn quota_admit_pending_release_refusal_leaves_estimate_unchanged_and_marks_full() {
    let guard = Arc::new(StorageGuard::default());
    let t0 = Instant::now();
    let shard = ShardQuotaKey::new("t1", "ns", "orders", false, 0);
    // Limit 160 MiB -> full margin M = 10 MiB (full at >= 150 MiB, clears < 140 MiB).
    let limit = 160 * MIB;
    guard.apply_storage_answer(
        StorageAnswerInput {
            control_plane_term: 1,
            full: true,
            tenants: vec![TenantAnswerInput {
                tenant_id: "t1".into(),
                limit_bytes: Some(limit),
                used_bytes: 100 * MIB,
                settled: true,
            }],
            namespaces: vec![],
            shards: vec![ShardAnswerInput {
                key: shard.clone(),
                incarnation: 1,
                bytes: 100 * MIB,
                replicas: 1,
            }],
        },
        vec![LocalShardSample {
            key: shard.clone(),
            incarnation: Some(1),
            counted_bytes: 100 * MIB,
            leading: true,
            replicas: 1,
        }],
        t0,
    );
    assert_eq!(guard.tenant_estimate_at("t1", t0), Some(100 * MIB));

    // One oversized publish well below limit - M is refused without changing
    // the estimate or marking the tenant full.
    let err = guard
        .admit_write_with_cost_at(&shard, 70 * MIB, false, t0)
        .expect_err("oversized write refused");
    assert!(matches!(
        err,
        BrokerError::StorageRefused {
            limit: StorageLimit::Tenant
        }
    ));
    assert_eq!(guard.tenant_estimate_at("t1", t0), Some(100 * MIB));
    guard
        .admit_group("t1", "ns", GroupRequest::Reposition)
        .expect("oversized refusal did not mark tenant full");

    // Admit 55 MiB (takes estimate to 155 MiB >= 150 MiB -> tenant becomes full).
    let pending = guard
        .admit_write_with_cost_at(&shard, 55 * MIB, false, t0)
        .expect("fits");
    assert!(pending.is_active());
    assert_eq!(guard.tenant_estimate_at("t1", t0), Some(155 * MIB));
    assert_eq!(
        limit_of(guard.admit_group("t1", "ns", GroupRequest::Reposition)),
        StorageLimit::Tenant
    );

    // Another 6 MiB while 55 MiB is pending is refused (155 + 6 > 160), leaving
    // the estimate at 155 MiB.
    let err = guard
        .admit_write_with_cost_at(&shard, 6 * MIB, false, t0)
        .expect_err("over limit while pending");
    assert!(matches!(
        err,
        BrokerError::StorageRefused {
            limit: StorageLimit::Tenant
        }
    ));
    assert_eq!(guard.tenant_estimate_at("t1", t0), Some(155 * MIB));

    // Finishing the write swaps pending into counted_bytes without dipping.
    pending.finish(Some(155 * MIB));
    assert_eq!(guard.tenant_estimate_at("t1", t0), Some(155 * MIB));

    // A dropped failed write releases its pending bytes cleanly.
    let failed = guard
        .admit_write_with_cost_at(&shard, 4 * MIB, false, t0)
        .expect("fits");
    assert_eq!(guard.tenant_estimate_at("t1", t0), Some(159 * MIB));
    drop(failed);
    assert_eq!(guard.tenant_estimate_at("t1", t0), Some(155 * MIB));
}

#[test]
fn follower_takeover_and_leadership_ping_pong_with_cp_down_stay_within_bound() {
    let broker_a = Arc::new(StorageGuard::default());
    let broker_b = Arc::new(StorageGuard::default());
    let t0 = Instant::now();
    let shard = ShardQuotaKey::new("t1", "ns", "orders", false, 0);
    // RF=3, shard at 10 MiB (30 MiB total), limit 36 MiB (room for 2 MiB single-copy).
    let answer = StorageAnswerInput {
        control_plane_term: 1,
        full: true,
        tenants: vec![TenantAnswerInput {
            tenant_id: "t1".into(),
            limit_bytes: Some(36 * MIB),
            used_bytes: 30 * MIB,
            settled: true,
        }],
        namespaces: vec![],
        shards: vec![ShardAnswerInput {
            key: shard.clone(),
            incarnation: 1,
            bytes: 10 * MIB,
            replicas: 3,
        }],
    };
    broker_a.apply_storage_answer(
        answer.clone(),
        vec![LocalShardSample {
            key: shard.clone(),
            incarnation: Some(1),
            counted_bytes: 10 * MIB,
            leading: true,
            replicas: 3,
        }],
        t0,
    );
    broker_b.apply_storage_answer(
        answer,
        vec![LocalShardSample {
            key: shard.clone(),
            incarnation: Some(1),
            counted_bytes: 10 * MIB,
            leading: false,
            replicas: 3,
        }],
        t0,
    );

    // Broker A admits 1 MiB (cost 3 MiB -> 33 MiB) and replicates to B.
    let w1 = broker_a
        .admit_write_with_cost_at(&shard, MIB, false, t0)
        .expect("a admits 1 MiB");
    w1.finish(Some(11 * MIB));
    assert_eq!(broker_a.tenant_estimate_at("t1", t0), Some(33 * MIB));

    // Control plane is now down. B catches up to 11 MiB as follower -> counts once!
    broker_b.refresh_shard_bytes(&shard, 11 * MIB);
    assert_eq!(broker_b.tenant_estimate_at("t1", t0), Some(33 * MIB));

    // Leadership moves A -> B (with control plane still down).
    broker_a.set_shard_leading(&shard, false, Some(11 * MIB), Some(3), Some(1));
    broker_b.set_shard_leading(&shard, true, Some(11 * MIB), Some(3), Some(1));
    assert_eq!(
        broker_a.tenant_estimate_at("t1", t0),
        Some(33 * MIB),
        "deposed leader still counts what it let in"
    );
    assert_eq!(
        broker_b.tenant_estimate_at("t1", t0),
        Some(33 * MIB),
        "new leader counts nothing twice"
    );

    // B admits the final 1 MiB (cost 3 MiB -> 36 MiB), replicates to A.
    let w2 = broker_b
        .admit_write_with_cost_at(&shard, MIB, false, t0)
        .expect("b admits final 1 MiB");
    w2.finish(Some(12 * MIB));
    broker_a.refresh_shard_bytes(&shard, 12 * MIB);
    assert_eq!(broker_b.tenant_estimate_at("t1", t0), Some(36 * MIB));

    // Leadership bounces B -> A -> B with control plane down: neither admits past 36 MiB.
    for round in 0..4 {
        let a_leads = round % 2 == 0;
        broker_a.set_shard_leading(&shard, a_leads, Some(12 * MIB), Some(3), Some(1));
        broker_b.set_shard_leading(&shard, !a_leads, Some(12 * MIB), Some(3), Some(1));
        let leader = if a_leads { &broker_a } else { &broker_b };
        let err = leader
            .admit_write_with_cost_at(&shard, 1, false, t0)
            .expect_err("at limit across ping-pong");
        assert!(matches!(
            err,
            BrokerError::StorageRefused {
                limit: StorageLimit::Tenant
            }
        ));
    }
}

#[test]
fn control_plane_failover_holds_higher_estimate_until_settled_or_two_intervals() {
    let guard = Arc::new(StorageGuard::default());
    let t0 = Instant::now();
    let shard = ShardQuotaKey::new("t1", "ns", "orders", false, 0);

    // Term 1 settled: 50 MiB used (10 MiB on this broker, 40 MiB elsewhere), limit 60 MiB.
    guard.apply_storage_answer(
        StorageAnswerInput {
            control_plane_term: 1,
            full: true,
            tenants: vec![TenantAnswerInput {
                tenant_id: "t1".into(),
                limit_bytes: Some(60 * MIB),
                used_bytes: 50 * MIB,
                settled: true,
            }],
            namespaces: vec![],
            shards: vec![ShardAnswerInput {
                key: shard.clone(),
                incarnation: 1,
                bytes: 10 * MIB,
                replicas: 1,
            }],
        },
        vec![LocalShardSample {
            key: shard.clone(),
            incarnation: Some(1),
            counted_bytes: 10 * MIB,
            leading: true,
            replicas: 1,
        }],
        t0,
    );
    assert_eq!(guard.tenant_estimate_at("t1", t0), Some(50 * MIB));

    // Control plane leader change (term 2), unsettled answer only sees 10 MiB.
    let t1 = t0 + Duration::from_secs(1);
    guard.apply_storage_answer(
        StorageAnswerInput {
            control_plane_term: 2,
            full: true,
            tenants: vec![TenantAnswerInput {
                tenant_id: "t1".into(),
                limit_bytes: Some(60 * MIB),
                used_bytes: 10 * MIB,
                settled: false,
            }],
            namespaces: vec![],
            shards: vec![ShardAnswerInput {
                key: shard.clone(),
                incarnation: 1,
                bytes: 10 * MIB,
                replicas: 1,
            }],
        },
        vec![LocalShardSample {
            key: shard.clone(),
            incarnation: Some(1),
            counted_bytes: 10 * MIB,
            leading: true,
            replicas: 1,
        }],
        t1,
    );
    // Held at 50 MiB before 2 intervals pass.
    assert_eq!(guard.tenant_estimate_at("t1", t1), Some(50 * MIB));
    assert!(
        guard
            .admit_write_with_cost_at(&shard, 15 * MIB, false, t1 + Duration::from_secs(5))
            .is_err(),
        "held pre-failover estimate still blocks 15 MiB write"
    );

    // After 2 intervals (HOLD_HIGH_DURATION), hold expires and new total applies.
    let t_after = t1 + HOLD_HIGH_DURATION;
    assert_eq!(guard.tenant_estimate_at("t1", t_after), Some(10 * MIB));
    let w = guard
        .admit_write_with_cost_at(&shard, 15 * MIB, false, t_after)
        .expect("hold expired");
    drop(w);
}

#[test]
fn limit_below_usage_keeps_polls_working_and_purge_refills_allowance() {
    let guard = Arc::new(StorageGuard::default());
    let t0 = Instant::now();
    let shard = ShardQuotaKey::new("t1", "ns", "orders", false, 0);
    // Limit 16 MiB (allowance = 1 MiB) set below current 40 MiB usage.
    guard.apply_storage_answer(
        StorageAnswerInput {
            control_plane_term: 1,
            full: true,
            tenants: vec![TenantAnswerInput {
                tenant_id: "t1".into(),
                limit_bytes: Some(16 * MIB),
                used_bytes: 40 * MIB,
                settled: true,
            }],
            namespaces: vec![],
            shards: vec![ShardAnswerInput {
                key: shard.clone(),
                incarnation: 1,
                bytes: 40 * MIB,
                replicas: 1,
            }],
        },
        vec![LocalShardSample {
            key: shard.clone(),
            incarnation: Some(1),
            counted_bytes: 40 * MIB,
            leading: true,
            replicas: 1,
        }],
        t0,
    );

    // Seeks are refused, but polls still pass until the 1 MiB allowance is spent.
    assert_eq!(
        limit_of(guard.admit_group("t1", "ns", GroupRequest::Reposition)),
        StorageLimit::Tenant
    );
    guard
        .admit_group("t1", "ns", GroupRequest::Consume)
        .expect("limit below usage does not stop polls");
    guard.wrote_group_bytes("t1", "ns", || MIB);
    assert_eq!(
        limit_of(guard.admit_group("t1", "ns", GroupRequest::Consume)),
        StorageLimit::Tenant
    );

    // A purge on the led shard frees 2 MiB and refills the group allowance.
    guard.refresh_shard_bytes(&shard, 38 * MIB);
    guard
        .admit_group("t1", "ns", GroupRequest::Consume)
        .expect("purge refilled the group allowance");
}

#[test]
fn simulated_cluster_overshoot_stays_under_design_formula() {
    // 4 brokers, each leading 1 shard of RF=3, writing 1 MiB/s per broker,
    // reporting every R=5s, limit 100 MiB.
    // Formula bound: sum_{j != b} w_j * F * S where S = 2*R = 10s, F = 3,
    // w_j = 1 MiB/s -> 3 * 1 * 3 * 10 = 90 MiB.
    const BROKERS: usize = 4;
    const RF: u32 = 3;
    const LIMIT: u64 = 100 * MIB;
    const RATE_PER_SEC: u64 = MIB;
    const REPORT_INTERVAL_SECS: usize = 5;

    let guards: Vec<Arc<StorageGuard>> = (0..BROKERS)
        .map(|_| Arc::new(StorageGuard::default()))
        .collect();
    let shards: Vec<ShardQuotaKey> = (0..BROKERS)
        .map(|i| ShardQuotaKey::new("t1", "ns", "orders", false, i as u32))
        .collect();
    let mut actual = [MIB; BROKERS];
    let mut cp_table = [MIB; BROKERS];
    let t0 = Instant::now();

    let push_answer = |b: usize, table: &[u64; BROKERS], actual: &[u64; BROKERS], now: Instant| {
        let total: u64 = table.iter().map(|&sz| sz * u64::from(RF)).sum();
        guards[b].apply_storage_answer(
            StorageAnswerInput {
                control_plane_term: 1,
                full: true,
                tenants: vec![TenantAnswerInput {
                    tenant_id: "t1".into(),
                    limit_bytes: Some(LIMIT),
                    used_bytes: total,
                    settled: true,
                }],
                namespaces: vec![],
                shards: vec![ShardAnswerInput {
                    key: shards[b].clone(),
                    incarnation: 1,
                    bytes: table[b],
                    replicas: RF,
                }],
            },
            vec![LocalShardSample {
                key: shards[b].clone(),
                incarnation: Some(1),
                counted_bytes: actual[b],
                leading: true,
                replicas: RF,
            }],
            now,
        );
    };

    for b in 0..BROKERS {
        push_answer(b, &cp_table, &actual, t0);
    }

    for sec in 1..=60 {
        let now = t0 + Duration::from_secs(sec as u64);
        for b in 0..BROKERS {
            if let Ok(pending) =
                guards[b].admit_write_with_cost_at(&shards[b], RATE_PER_SEC, false, now)
            {
                actual[b] += RATE_PER_SEC;
                pending.finish(Some(actual[b]));
            }
            // Staggered report rounds every R=5s.
            if (sec + b) % REPORT_INTERVAL_SECS == 0 {
                cp_table[b] = actual[b];
                push_answer(b, &cp_table, &actual, now);
            }
        }
    }

    let final_total: u64 = actual.iter().map(|&sz| sz * u64::from(RF)).sum();
    let formula_bound = LIMIT
        + ((BROKERS - 1) as u64) * RATE_PER_SEC * u64::from(RF) * (2 * REPORT_INTERVAL_SECS as u64);
    assert!(
        final_total <= formula_bound,
        "final total {final_total} exceeded formula bound {formula_bound}"
    );
    assert!(
        final_total >= LIMIT,
        "cluster should reach limit before stopping, got {final_total}"
    );
}
