//! Unit tests for control-plane storage usage accounting, pagination, deltas,
//! stale-report rejection, disk_low tracking, and multi-batch checkpointing.

use std::collections::BTreeMap;
use std::time::Instant;

use super::*;
use crate::model::{RetentionPolicy, ShardState, Stream};

const MIB: u64 = MIN_SHARD_STORAGE_BYTES;

fn node(id: &str, incarnation: u64, storage_id: &str) -> Node {
    let mut n = crate::store::contract::nodes::node(id, 7000 + incarnation as u16);
    n.status.incarnation = incarnation;
    n.status.storage_id = Some(storage_id.to_string());
    n
}

fn stream_assignment(
    tenant: &str,
    ns: &str,
    stream: &str,
    shard: u32,
    incarnation: u64,
    leader: &str,
    replicas: &[&str],
) -> ShardAssignment {
    ShardAssignment {
        key: ShardKey {
            tenant_id: tenant.to_string(),
            namespace: ns.to_string(),
            stream: stream.to_string(),
            kind: ShardKind::Stream,
            shard,
        },
        leader: leader.to_string(),
        replicas: replicas.iter().map(|s| (*s).to_string()).collect(),
        generation: 1,
        state: ShardState::Active,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        placed: None,
        switch: None,
        raft: Default::default(),
        readmitted: Default::default(),
    }
}

fn durable_stream(tenant: &str, ns: &str, stream: &str, incarnation: u64) -> Stream {
    Stream {
        tenant_id: tenant.to_string(),
        namespace: ns.to_string(),
        stream: stream.to_string(),
        kind: crate::model::StreamKind::Stream,
        shards: 1,
        retention: RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: crate::model::ConsistencyLevel::Quorum,
        delivery: crate::model::DeliveryGuarantee::AtLeastOnce,
        durable: true,
        replication_factor: 3,
        region: None,
        mount: None,
        routing: Default::default(),
        incarnation,
    }
}

#[test]
fn leader_change_does_not_double_count_and_stale_reports_are_ignored() {
    let mut table = StorageUsageTable::new(1, std::iter::empty());
    let broker_a = node("broker-a", 1, "0000000000000000000000000000000a");
    let broker_b = node("broker-b", 1, "0000000000000000000000000000000b");
    let broker_c = node("broker-c", 1, "0000000000000000000000000000000c");
    let outsider = node("broker-z", 1, "0000000000000000000000000000000f");
    let catalog = CatalogView::from_parts(
        vec![stream_assignment(
            "t1",
            "ns1",
            "orders",
            0,
            1,
            "broker-a",
            &["broker-b", "broker-c"],
        )],
        &[durable_stream("t1", "ns1", "orders", 1)],
        &[],
        Default::default(),
    );

    // Before any report: counted at 1 MiB * 3 replicas, not yet settled.
    let before = table.tenant_usage("t1", &catalog);
    assert_eq!(before.used_bytes, 3 * MIB);
    assert!(!before.settled);

    // Unassigned broker cannot set the shard's size.
    let outsider_req = StorageUsageReportRequest {
        incarnation: 1,
        storage_id: outsider.status.storage_id.clone().unwrap(),
        sequence: 1,
        control_plane_term: 1,
        full: true,
        disk_low: false,
        answer_version: None,
        answers_after: None,
        shards: vec![ShardStorageReport {
            tenant_id: "t1".into(),
            namespace: "ns1".into(),
            stream: "orders".into(),
            kind: ShardKind::Stream,
            shard: 0,
            incarnation: 1,
            term: 99,
            bytes: 999 * MIB,
        }],
        kept_bytes: BTreeMap::new(),
    };
    table
        .apply_report("broker-z", &outsider, &catalog, &outsider_req)
        .expect("outsider request");
    assert_eq!(table.tenant_usage("t1", &catalog).used_bytes, 3 * MIB);

    // broker-a leads at term 5, reports 4 MiB at sequence 10.
    let req_a = StorageUsageReportRequest {
        incarnation: 1,
        storage_id: broker_a.status.storage_id.clone().unwrap(),
        sequence: 10,
        control_plane_term: 1,
        full: true,
        disk_low: false,
        answer_version: None,
        answers_after: None,
        shards: vec![ShardStorageReport {
            tenant_id: "t1".into(),
            namespace: "ns1".into(),
            stream: "orders".into(),
            kind: ShardKind::Stream,
            shard: 0,
            incarnation: 1,
            term: 5,
            bytes: 4 * MIB,
        }],
        kept_bytes: BTreeMap::from([("t1".to_string(), 1234)]),
    };
    table
        .apply_report("broker-a", &broker_a, &catalog, &req_a)
        .expect("broker-a report");
    let usage = table.tenant_usage("t1", &catalog);
    assert_eq!(usage.used_bytes, 12 * MIB);
    assert!(usage.settled);
    assert_eq!(usage.kept_bytes, 1234);

    // Delayed request at same term and older sequence (9 < 10) is ignored.
    let stale_seq = StorageUsageReportRequest {
        sequence: 9,
        shards: vec![ShardStorageReport {
            bytes: 2 * MIB,
            ..req_a.shards[0].clone()
        }],
        ..req_a.clone()
    };
    table
        .apply_report("broker-a", &broker_a, &catalog, &stale_seq)
        .expect("stale seq ignored");
    assert_eq!(table.tenant_usage("t1", &catalog).used_bytes, 12 * MIB);

    // Leader moves to broker-b at term 6, reports 5 MiB: replaces without double-counting.
    let req_b = StorageUsageReportRequest {
        incarnation: 1,
        storage_id: broker_b.status.storage_id.clone().unwrap(),
        sequence: 1,
        control_plane_term: 1,
        full: true,
        disk_low: false,
        answer_version: None,
        answers_after: None,
        shards: vec![ShardStorageReport {
            tenant_id: "t1".into(),
            namespace: "ns1".into(),
            stream: "orders".into(),
            kind: ShardKind::Stream,
            shard: 0,
            incarnation: 1,
            term: 6,
            bytes: 5 * MIB,
        }],
        kept_bytes: BTreeMap::new(),
    };
    table
        .apply_report("broker-b", &broker_b, &catalog, &req_b)
        .expect("broker-b report");
    assert_eq!(table.tenant_usage("t1", &catalog).used_bytes, 15 * MIB);

    // Late report from broker-a at old term 5 is ignored even with higher sequence.
    let stale_term = StorageUsageReportRequest {
        sequence: 99,
        shards: vec![ShardStorageReport {
            term: 5,
            bytes: 2 * MIB,
            ..req_a.shards[0].clone()
        }],
        ..req_a
    };
    table
        .apply_report("broker-a", &broker_a, &catalog, &stale_term)
        .expect("stale term ignored");
    assert_eq!(table.tenant_usage("t1", &catalog).used_bytes, 15 * MIB);

    // broker-c reports disk_low = true; broker-a sees broker-c in low_disk_nodes.
    let req_c = StorageUsageReportRequest {
        incarnation: 1,
        storage_id: broker_c.status.storage_id.clone().unwrap(),
        sequence: 1,
        control_plane_term: 1,
        full: false,
        disk_low: true,
        answer_version: None,
        answers_after: None,
        shards: Vec::new(),
        kept_bytes: BTreeMap::new(),
    };
    table
        .apply_report("broker-c", &broker_c, &catalog, &req_c)
        .expect("broker-c low disk");
    let ans = table
        .apply_report(
            "broker-a",
            &broker_a,
            &catalog,
            &StorageUsageReportRequest {
                incarnation: 1,
                storage_id: broker_a.status.storage_id.clone().unwrap(),
                sequence: 100,
                control_plane_term: 1,
                full: false,
                disk_low: false,
                answer_version: None,
                answers_after: None,
                shards: Vec::new(),
                kept_bytes: BTreeMap::new(),
            },
        )
        .expect("broker-a answer");
    assert_eq!(ans.low_disk_nodes, vec!["broker-c".to_string()]);
}

#[test]
fn answers_past_1024_rows_arrive_whole_and_lost_answer_triggers_full_replacement() {
    let mut table = StorageUsageTable::new(3, std::iter::empty());
    let broker_a = node("broker-a", 1, "0000000000000000000000000000000a");
    let mut assignments = Vec::new();
    let mut streams = Vec::new();
    for i in 0..1200u32 {
        let name = format!("s{i:04}");
        assignments.push(stream_assignment("t1", "ns1", &name, 0, 1, "broker-a", &[]));
        streams.push(durable_stream("t1", "ns1", &name, 1));
    }
    let catalog = CatalogView::from_parts(assignments, &streams, &[], Default::default());

    // Page 1 of full answer (> 1024 rows across 1 tenant + 1 ns + 1200 shards = 1202 rows).
    let page1 = table
        .apply_report(
            "broker-a",
            &broker_a,
            &catalog,
            &StorageUsageReportRequest {
                incarnation: 1,
                storage_id: broker_a.status.storage_id.clone().unwrap(),
                sequence: 1,
                control_plane_term: 3,
                full: true,
                disk_low: false,
                answer_version: None,
                answers_after: None,
                shards: Vec::new(),
                kept_bytes: BTreeMap::new(),
            },
        )
        .expect("page 1");
    assert!(page1.full);
    assert_eq!(
        page1.tenants.len() + page1.namespaces.len() + page1.shards.len(),
        MAX_STORAGE_USAGE_ROWS
    );
    let cursor = page1.next_cursor.clone().expect("second page cursor");

    // Fetch page 2 with cursor; answer arrives whole across 2 pages.
    let page2 = table
        .apply_report(
            "broker-a",
            &broker_a,
            &catalog,
            &StorageUsageReportRequest {
                incarnation: 1,
                storage_id: broker_a.status.storage_id.clone().unwrap(),
                sequence: 2,
                control_plane_term: 3,
                full: false,
                disk_low: false,
                answer_version: None,
                answers_after: Some(cursor),
                shards: Vec::new(),
                kept_bytes: BTreeMap::new(),
            },
        )
        .expect("page 2");
    assert_eq!(page2.answer_version, page1.answer_version);
    assert_eq!(page2.next_cursor, None);
    let total_shards = page1.shards.len() + page2.shards.len();
    assert_eq!(total_shards, 1200);

    // Echoing the applied answer_version produces a delta (full == false).
    let delta = table
        .apply_report(
            "broker-a",
            &broker_a,
            &catalog,
            &StorageUsageReportRequest {
                incarnation: 1,
                storage_id: broker_a.status.storage_id.clone().unwrap(),
                sequence: 3,
                control_plane_term: 3,
                full: false,
                disk_low: false,
                answer_version: Some(page1.answer_version.clone()),
                answers_after: None,
                shards: Vec::new(),
                kept_bytes: BTreeMap::new(),
            },
        )
        .expect("delta");
    assert!(!delta.full);
    assert!(delta.shards.is_empty());

    // Simulate `delta` being lost on the wire: broker echoes `page1.answer_version`
    // again instead of `delta.answer_version`, so leader sends a full answer!
    let recovered = table
        .apply_report(
            "broker-a",
            &broker_a,
            &catalog,
            &StorageUsageReportRequest {
                incarnation: 1,
                storage_id: broker_a.status.storage_id.clone().unwrap(),
                sequence: 4,
                control_plane_term: 3,
                full: false,
                disk_low: false,
                answer_version: Some(page1.answer_version),
                answers_after: None,
                shards: Vec::new(),
                kept_bytes: BTreeMap::new(),
            },
        )
        .expect("recovered full answer");
    assert!(
        recovered.full,
        "a lost answer must be followed by a full one"
    );
    assert!(recovered.next_cursor.is_some());
}

#[test]
fn checkpoint_over_1024_rows_chunks_into_multiple_entries_and_delete_prunes() {
    let mut table = StorageUsageTable::new(1, std::iter::empty());
    let broker_a = node("broker-a", 1, "0000000000000000000000000000000a");
    let mut assignments = Vec::new();
    let mut streams = Vec::new();
    let mut reports_batch1 = Vec::new();
    let mut reports_batch2 = Vec::new();
    for i in 0..1100u32 {
        let name = format!("s{i:04}");
        assignments.push(stream_assignment("t1", "ns1", &name, 0, 1, "broker-a", &[]));
        streams.push(durable_stream("t1", "ns1", &name, 1));
        let report = ShardStorageReport {
            tenant_id: "t1".into(),
            namespace: "ns1".into(),
            stream: name,
            kind: ShardKind::Stream,
            shard: 0,
            incarnation: 1,
            term: 1,
            bytes: 2 * MIB,
        };
        if reports_batch1.len() < MAX_STORAGE_USAGE_ROWS {
            reports_batch1.push(report);
        } else {
            reports_batch2.push(report);
        }
    }
    let catalog = CatalogView::from_parts(assignments, &streams, &[], Default::default());
    for (seq, batch) in [reports_batch1, reports_batch2].into_iter().enumerate() {
        table
            .apply_report(
                "broker-a",
                &broker_a,
                &catalog,
                &StorageUsageReportRequest {
                    incarnation: 1,
                    storage_id: broker_a.status.storage_id.clone().unwrap(),
                    sequence: (seq + 1) as u64,
                    control_plane_term: 1,
                    full: true,
                    disk_low: false,
                    answer_version: None,
                    answers_after: None,
                    shards: batch,
                    kept_bytes: BTreeMap::new(),
                },
            )
            .expect("ingest batch");
    }
    assert_eq!(table.shard_row_count(), 1100);

    // Checkpoint splits 1100 rows into 2 entries (1024 + 76).
    let batches = table.collect_checkpoint_batches(Instant::now(), true);
    assert_eq!(batches.len(), 2);
    assert_eq!(batches[0].len(), MAX_STORAGE_USAGE_ROWS);
    assert_eq!(batches[1].len(), 76);
    for batch in &batches {
        table.mark_checkpointed(batch);
    }

    // Nothing moved by >= 1 MiB yet -> 0 batches.
    assert!(
        table
            .collect_checkpoint_batches(Instant::now(), true)
            .is_empty()
    );

    // Delete one stream -> removes its row.
    table.prune(&StorageUsagePrune::Resource {
        tenant_id: "t1".into(),
        namespace: "ns1".into(),
        name: "s0000".into(),
        kind: ShardKind::Stream,
    });
    assert_eq!(table.shard_row_count(), 1099);
}
