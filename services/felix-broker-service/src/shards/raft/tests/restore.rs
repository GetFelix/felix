//! A whole-cluster restore from a backup point on three brokers: the point
//! read from the leader under load, `restore-point` over the leader's
//! copy, a wiped cluster, and the re-form at the point.

use std::collections::BTreeMap;

use felix_storage::raft_copy::{
    BrokerReport, DEFAULT_OFFSET_GAP, GroupRecord, PlanView, RESTORE_OFFSETS_PER_MILLI, RestoreAt,
    SurveyStep, VoterId, WireStart, first_probes, plan_starts, survey_step,
};

use super::reform::{copies, next_epoch, read, rejoin, start, survey, with_target};

/// The control plane's clock when the restores here are planned, in Unix ms.
const PLANNED_AT: u64 = 1_800_000_000_000;

/// Where a restore planned then with the default gap starts its epoch.
const LINE: u64 = RESTORE_OFFSETS_PER_MILLI * PLANNED_AT + DEFAULT_OFFSET_GAP;
use super::*;
use crate::shards::raft::reform_survey::SurveyKind;
use crate::shards::routing::EngineShards;

/// Publish `count` records on `member` while the point is read from it,
/// halfway through. Returns every acknowledged offset with its payload, and
/// the point.
async fn publish_under_a_point(
    member: &Member,
    key: &ShardKey,
    term: u64,
    count: usize,
) -> (Vec<(u64, &'static [u8])>, Point) {
    let (half_tx, half_rx) = tokio::sync::oneshot::channel();
    let load = async {
        let mut half_tx = Some(half_tx);
        let mut acked = Vec::new();
        for n in 0..count {
            let payload: &'static [u8] = Box::leak(format!("r{n}").into_bytes().into_boxed_slice());
            acked.push((member.publish(term, payload).await, payload));
            if n == count / 2
                && let Some(tx) = half_tx.take()
            {
                let _ = tx.send(());
            }
        }
        acked
    };
    let point = async {
        half_rx.await.expect("half way");
        member
            .shards
            .backup_members()
            .await
            .into_iter()
            .find(|read| read.key == *key)
            .and_then(point_of)
            .expect("the leader gives an end")
    };
    tokio::join!(load, point)
}

/// A backup point's end, and the term of the entry below it.
type Point = (u64, Option<u64>);

fn point_of(read: crate::shards::routing::BackupMember) -> Option<Point> {
    Some((read.committed_end?, read.end_term))
}

/// What `felixctl backup-point` writes for `orders` led by `leader`.
fn manifest(
    kind: &str,
    name: &str,
    leader: &str,
    (point, end_term): Point,
) -> crate::restore::Manifest {
    serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "name": "nightly",
        "shards": [{
            "tenant_id": "t1", "namespace": "ns", "name": name, "shard": 0,
            "kind": kind, "leader": leader, "incarnation": INCARNATION,
            "end_term": end_term, "logs": { "records": point }
        }]
    }))
    .expect("manifest")
}

/// The voters of `key` as the members hold them now.
fn seed_of(members: &[Member], key: &ShardKey) -> BTreeSet<VoterId<String>> {
    members
        .iter()
        .map(|member| {
            let status = member.shards.runtime.status(key).expect("open");
            (member.name.to_string(), status.member.copy)
        })
        .collect()
}

/// Stop every member. The leader's directory, taken after the point, is the
/// copy; the others are dropped.
async fn stop_keeping(
    net: &Arc<Loopback>,
    members: &mut Vec<Member>,
    leader_name: &str,
) -> tempfile::TempDir {
    let mut root = None;
    for member in members.drain(..) {
        EngineShards::shutdown(&*member.shards).await;
        net.forget(member.name);
        if member.name == leader_name {
            root = Some(member.root);
        }
    }
    root.expect("the leader's root")
}

/// Bring the brokers back: the leader on its cut copy, the others empty, all
/// holding `placed`.
async fn restart(
    net: &Arc<Loopback>,
    root: tempfile::TempDir,
    leader_name: &str,
    cache: bool,
    finalized: bool,
    placed: &ShardAssignment,
) -> Vec<Member> {
    let mut root = Some(root);
    let mut members = Vec::new();
    for name in BROKERS {
        let kept = root.take_if(|_| name == leader_name);
        let root = kept.unwrap_or_else(|| tempfile::tempdir().expect("tempdir"));
        members.push(start_on(net, name, root, cache, finalized).await);
    }
    for member in &members {
        member.shards.take(&mut assignments([placed.clone()])).await;
    }
    members
}

/// A fleet that finalized the offset rule, re-forms in offsets and batch
/// entries, so a stream shard's indexes and offsets part.
fn finalized_fleet() -> Arc<felix_common::fleet::FleetGate> {
    use felix_common::fleet::{RAFT_BATCH_ENTRIES, RAFT_REFORM_OFFSETS, RAFT_SNAPSHOT_OFFSETS};
    let features = [
        RAFT_SNAPSHOT_OFFSETS,
        RAFT_REFORM_OFFSETS,
        RAFT_BATCH_ENTRIES,
    ]
    .map(|f| f.name());
    Arc::new(felix_common::fleet::FleetGate::seeded(features, features))
}

/// A member on `root` holding `orders`, or with `cache` `sessions`. With
/// `finalized` its fleet is [`finalized_fleet`].
async fn start_on(
    net: &Arc<Loopback>,
    name: &'static str,
    root: tempfile::TempDir,
    cache: bool,
    finalized: bool,
) -> Member {
    let broker = if cache {
        cache_broker_of(root.path(), "sessions", 3).await
    } else {
        let (level, fsync) = (ConsistencyLevel::Quorum, FsyncMode::None);
        broker_at(root.path(), 3, INCARNATION, level, fsync).await
    };
    let fleet = if finalized {
        broker.allow_raft_batch_entries_when(|| true);
        finalized_fleet()
    } else {
        no_fleet()
    };
    Member::assemble(net, name, root, broker, fleet)
}

/// Stop and survey the restored group as `reform plan --restore-point`
/// does, with a plan at `point` and the default gap, in offsets when the
/// fleet finalized them.
async fn replan(
    members: &[Member],
    key: &ShardKey,
    seed: BTreeSet<VoterId<String>>,
    point: u64,
    offsets: bool,
) -> (PlanView, BTreeMap<String, WireStart>) {
    let record = GroupRecord {
        incarnation: INCARNATION,
        bases: Vec::new(),
        floor: None,
        offset_floor: None,
        placed: Some(BROKERS.iter().map(|name| name.to_string()).collect()),
        dead: BTreeSet::new(),
        seed: Some(seed.clone()),
        ordered: Some(vec![seed]),
        restore: Some(RestoreAt {
            end: point,
            gap: DEFAULT_OFFSET_GAP,
            planned_at_millis: PLANNED_AT,
        }),
        next_offset: None,
        offsets,
    };
    let mut asked = first_probes(&record);
    let mut reports = BTreeMap::new();
    for member in members {
        let stop = survey(key, SurveyKind::Stop, 0, asked.clone());
        let report = member.shards.stop_for_reform(&stop).await.expect("stopped");
        reports.insert(member.name.to_string(), report);
    }
    loop {
        let parsed: BTreeMap<String, BrokerReport<String>> = reports
            .iter()
            .map(|(name, wire)| (name.clone(), wire.clone().try_into().expect("version")))
            .collect();
        match survey_step(&record, &parsed, &asked) {
            SurveyStep::Planned(view) => {
                // The wiped copies' votes are unknown: the operator accepts.
                let starts = plan_starts(&record, &parsed, true).expect("starts");
                return (*view, starts);
            }
            SurveyStep::Ask(next) => {
                asked = next;
                for member in members {
                    let again = survey(key, SurveyKind::Survey, 0, asked.clone());
                    let report = read(member, again).await.expect("read");
                    reports.insert(member.name.to_string(), report);
                }
            }
            other => panic!("no plan: {other:?}"),
        }
    }
}

/// **A Raft group restored at a backup point re-forms from the leader's
/// cut copy**: every record acknowledged below the point reads back,
/// nothing at or past it does, and the next publish lands past the gap.
/// The point is read while publishes run; the followers' copies are wiped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_restored_at_a_backup_point_re_forms_at_it() {
    let (net, mut members, leader) = trio().await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    let (acked, (point, end_term)) =
        publish_under_a_point(&members[leader], &orders, term, 24).await;
    assert!(
        acked.iter().any(|(offset, _)| *offset >= point),
        "nothing landed past the point {point}"
    );
    let seed = seed_of(&members, &orders);
    let leader_name = members[leader].name;
    let root = stop_keeping(&net, &mut members, leader_name).await;
    {
        let broker = broker_at(
            root.path(),
            3,
            INCARNATION,
            ConsistencyLevel::Quorum,
            FsyncMode::None,
        )
        .await;
        let storage = broker.durable_storage().cloned();
        let cut = crate::restore::restore(
            &manifest("stream", "orders", leader_name, (point, end_term)),
            Some(leader_name),
            root.path(),
            &broker,
            storage,
        )
        .await
        .expect("restore-point");
        assert_eq!(cut, 1);
    }
    let placed = replicated();
    let members = restart(&net, root, leader_name, false, false, &placed).await;
    let (view, starts) = replan(&members, &orders, seed, point, false).await;
    assert_eq!(
        view.base_last.map(|(index, _, _)| index + 1),
        Some(point),
        "{view:?}"
    );
    assert_eq!(
        view.first_index,
        RESTORE_OFFSETS_PER_MILLI * PLANNED_AT + DEFAULT_OFFSET_GAP,
        "{view:?}"
    );

    let next = next_epoch(placed, &view);
    let now = start(&members, &orders, &next, &starts).await;
    let term = members[now].shards.leading(&orders).expect("term");
    let after = members[now].publish(term, b"after").await;
    assert!(
        after >= view.first_index,
        "offset {after} is inside the gap"
    );

    let mut want: Vec<(u64, &[u8])> = acked
        .iter()
        .filter(|(offset, _)| *offset < point)
        .map(|(offset, payload)| (*offset, *payload))
        .collect();
    want.push((after, b"after"));
    let mut got = Vec::new();
    let mut from = 0;
    loop {
        let read = members[now]
            .broker
            .read_durable("t1", "ns", "orders", 0, from, 1 << 20)
            .await
            .expect("read");
        let Some(last) = read.last() else { break };
        from = last.offset + 1;
        got.extend(
            read.iter()
                .map(|record| (record.offset, record.payload.to_vec())),
        );
        if from > after {
            break;
        }
    }
    let got: Vec<(u64, &[u8])> = got
        .iter()
        .map(|(offset, payload)| (*offset, &payload[..]))
        .collect();
    assert_eq!(got, want);
    stop(&members).await;
}

/// [`next_epoch`], with the first offset and lost range the plan records
/// when it was made in offsets.
fn next_epoch_of(placed: ShardAssignment, view: &PlanView, offsets: bool) -> ShardAssignment {
    let mut next = next_epoch(placed, view);
    if offsets {
        let bases = next.raft_bases.as_mut().expect("bases");
        let base = bases.bases.last_mut().expect("a base");
        base.first_offset = view.first_offset;
        base.lost_end = view.lost_end;
    }
    next
}

/// Publish `payloads` on `member` as one batch and return each record's
/// offset.
async fn publish_batch(
    member: &Member,
    term: u64,
    payloads: &[&'static [u8]],
) -> Vec<(u64, &'static [u8])> {
    use crate::serving::direct_publish::publish_direct;
    let orders = key("orders", 0);
    let handle = member
        .broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");
    let batch: Vec<bytes::Bytes> = payloads
        .iter()
        .map(|payload| bytes::Bytes::from_static(payload))
        .collect();
    let base = publish_direct(
        &member.broker,
        None,
        &member.engine,
        target(handle, &orders, term),
        &batch,
        None,
        Duration::from_secs(10),
    )
    .await
    .unwrap_or_else(|err| panic!("{} refused a batch: {err:?}", member.name))
    .expect("an offset");
    (base..).zip(payloads.iter().copied()).collect()
}

/// Every record `member` serves from `from` up to `end`.
async fn served_from(member: &Member, from: u64, end: u64) -> Vec<(u64, Vec<u8>)> {
    let mut got = Vec::new();
    let mut from = from;
    while from < end {
        let read = member
            .broker
            .read_durable("t1", "ns", "orders", 0, from, 1 << 20)
            .await
            .expect("read");
        let Some(last) = read.last() else { break };
        from = last.offset + 1;
        got.extend(
            read.iter()
                .map(|record| (record.offset, record.payload.to_vec())),
        );
    }
    got
}

/// Whether `member` applied the offset-rule marker in `key`'s group.
fn marked(member: &Member, key: &ShardKey) -> bool {
    member.shards.runtime.status(key).expect("open").offset_rule
}

/// **A stream group whose indexes and offsets have parted restores at its
/// point.** The fleet finalized the offset rule and batch entries, so the
/// log holds entries with no record (the marker, a trim just below the
/// point and one just above it) and entries with several. The point is an
/// offset below the base's next index. The plan, made in offsets, takes the
/// cut copy as its base; every record below the point reads back at its
/// offset on the leader and on the two brokers that came back empty, none
/// at or past it does, and new records land on the time line.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_with_batch_and_blank_entries_restores_at_its_point_in_offsets() {
    let net = Arc::new(Loopback::default());
    let orders = key("orders", 0);
    let mut members = Vec::new();
    for name in BROKERS {
        let root = tempfile::tempdir().expect("tempdir");
        members.push(start_on(&net, name, root, false, true).await);
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, replicated()).await;
    let leader = served(&members).await;
    let lead = &members[leader];
    lead.broker.allow_raft_head_trims_when(|| true);
    let term = lead.shards.leading(&orders).expect("term");

    // Until the marker commits an entry takes one offset, so the two count
    // alike. Past it the index runs ahead. The records written meanwhile
    // put the marker inside the log.
    let mut acked: Vec<(u64, &'static [u8])> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let n = acked.len();
        let payload: &'static [u8] = Box::leak(format!("w{n}").into_bytes().into_boxed_slice());
        let offset = lead.publish(term, payload).await;
        acked.push((offset, payload));
        if marked(lead, &orders) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the leader never wrote the offset-rule marker"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    acked.extend(publish_batch(lead, term, &[b"b0", b"b1", b"b2"]).await);
    // Four records more than entries, against three entries with none
    // (the marker and the two trims), so the two counts cannot meet again.
    acked.extend(publish_batch(lead, term, &[b"c0", b"c1", b"c2"]).await);
    let tail = acked.last().expect("acked").0 + 1;
    // An entry with no record just below the point.
    let floor = acked[1].0;
    super::trim::trim(&lead.broker, &lead.engine, term, floor, tail)
        .await
        .expect("trimmed below the point");
    let (point, end_term) = lead
        .shards
        .backup_members()
        .await
        .into_iter()
        .find(|read| read.key == orders)
        .and_then(point_of)
        .expect("the leader gives an end");
    assert_eq!(point, tail, "the point is the offset after the last record");
    // And one just above it, then records the restore must not bring back.
    let late_floor = acked[2].0;
    super::trim::trim(&lead.broker, &lead.engine, term, late_floor, tail)
        .await
        .expect("trimmed above the point");
    let mut late = publish_batch(lead, term, &[b"l0", b"l1", b"l2"]).await;
    late.push((lead.publish(term, b"l3").await, b"l3"));
    assert!(late.iter().all(|(offset, _)| *offset >= point));

    let seed = seed_of(&members, &orders);
    let leader_name = members[leader].name;
    let root = stop_keeping(&net, &mut members, leader_name).await;
    {
        let (level, fsync) = (ConsistencyLevel::Quorum, FsyncMode::None);
        let broker = broker_at(root.path(), 3, INCARNATION, level, fsync).await;
        let storage = broker.durable_storage().cloned();
        let cut = crate::restore::restore(
            &manifest("stream", "orders", leader_name, (point, end_term)),
            Some(leader_name),
            root.path(),
            &broker,
            storage,
        )
        .await
        .expect("restore-point");
        assert_eq!(cut, 1);
    }
    let placed = replicated();
    let members = restart(&net, root, leader_name, false, true, &placed).await;
    let (view, starts) = replan(&members, &orders, seed, point, true).await;
    let (base_index, _, _) = view.base_last.expect("a base");
    assert_ne!(
        base_index + 1,
        point,
        "the base's next index is its next offset: {view:?}"
    );
    assert_eq!(view.source_broker, leader_name, "{view:?}");
    assert_eq!(view.first_index, LINE, "{view:?}");
    assert_eq!(view.first_offset, Some(LINE), "{view:?}");
    assert!(view.needs_accept_loss, "{view:?}");

    let next = next_epoch_of(placed, &view, true);
    let now = start(&members, &orders, &next, &starts).await;
    assert_eq!(members[now].name, leader_name, "only the cut copy votes");
    let term = members[now].shards.leading(&orders).expect("term");
    let mut after = vec![(members[now].publish(term, b"after").await, &b"after"[..])];
    assert_eq!(
        after[0].0, LINE,
        "the epoch's first record is at its first offset"
    );
    after.extend(publish_batch(&members[now], term, &[b"n0", b"n1"]).await);
    after.push((members[now].publish(term, b"n2").await, b"n2"));
    let end = after.last().expect("after").0 + 1;
    assert_eq!(end, LINE + 4, "the new epoch gave out {after:?}");

    // What the log serves from its floor: a trim written past the point at
    // the same offset stays with the cut, so the floor is one of the two.
    let log = members[now].shards.log_of(&orders).await.expect("log");
    let served_floor = log.readable_base();
    assert!(
        served_floor == floor || served_floor == late_floor,
        "the restored floor {served_floor} is neither trim's"
    );
    let want: Vec<(u64, Vec<u8>)> = acked
        .iter()
        .filter(|(offset, _)| (served_floor..point).contains(offset))
        .chain(&after)
        .map(|(offset, payload)| (*offset, payload.to_vec()))
        .collect();
    assert_eq!(served_from(&members[now], served_floor, end).await, want);
    // Nothing between the point and the line, from any offset in it.
    let past = served_from(&members[now], point, LINE).await;
    assert_eq!(
        past.first(),
        want.iter().find(|(offset, _)| *offset >= LINE)
    );

    // The two emptied brokers pull the base, join and serve the same.
    let target = copies(&members, &orders);
    rejoin(&members, &orders, &next, now, target.clone(), false).await;
    let fed = with_target(&next, target);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let shards = &members[now].shards;
        let joined = shards
            .runtime
            .voters(&orders)
            .is_some_and(|voters| voters.len() == members.len())
            && shards
                .runtime
                .status(&orders)
                .is_some_and(|status| status.membership == MembershipProgress::Settled);
        if joined {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the emptied brokers never joined: {:?}",
            shards.runtime.voters(&orders)
        );
        for member in &members {
            if member.name != leader_name {
                member.shards.take(&mut assignments([fed.clone()])).await;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let term = members[now].shards.leading(&orders).expect("term");
    let last = members[now].publish(term, b"joined").await;
    assert_eq!(last, end, "the joined group skipped or reused an offset");
    let mut want = want;
    want.push((last, b"joined".to_vec()));
    for member in &members {
        until("the member applies the leader's tail", || {
            member.engine.committed_bound(&orders) == felix_broker::ReadBound::Committed(last + 1)
        })
        .await;
        assert_eq!(
            served_from(member, served_floor, last + 1).await,
            want,
            "{} serves another log",
            member.name
        );
    }
    stop(&members).await;
}

/// **A cache group restored at a backup point keeps what was written below
/// it**: values, their versions and TTLs read back, nothing written after the
/// point does, a compare-and-set against a restored version applies, and the
/// next write commits past the gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_group_restored_at_a_backup_point_re_forms_at_it() {
    a_cache_group_re_forms_at_its_point(false).await;
}

/// The same on a fleet that plans in offsets: a cache shard's offsets are
/// its indexes, so the base ends at the point in both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_group_restored_on_a_finalized_fleet_re_forms_at_its_point() {
    a_cache_group_re_forms_at_its_point(true).await;
}

async fn a_cache_group_re_forms_at_its_point(finalized: bool) {
    use crate::serving::cache_routing::{apply_cache_request, put_request};
    use crate::serving::forward::{CacheRequest, ForwardCredential};
    use felix_storage::CacheCondition;

    let net = Arc::new(Loopback::default());
    let sessions = ShardKey {
        kind: ShardKind::Cache,
        ..key("sessions", 0)
    };
    let mut placed = assigned(sessions.clone(), INCARNATION);
    placed.replicas = BROKERS.iter().map(|name| name.to_string()).collect();
    let mut members = Vec::new();
    for name in BROKERS {
        let root = tempfile::tempdir().expect("tempdir");
        members.push(start_on(&net, name, root, true, finalized).await);
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, placed.clone()).await;
    let mut leader = None;
    until("a member serves its term", || {
        leader = members
            .iter()
            .position(|member| member.shards.leading(&sessions).is_some());
        leader.is_some()
    })
    .await;
    let leader = leader.expect("a leader");
    let cache = |member: &Member, name: &'static str, request: CacheRequest| {
        let engine = Arc::clone(&member.engine);
        let ingress = ingress(&member.shards);
        async move {
            apply_cache_request(
                (&engine, Duration::from_secs(10)),
                Some(&ingress),
                None,
                &ForwardCredential::from(""),
                "t1",
                "ns",
                "sessions",
                name,
                request,
                None,
            )
            .await
            .expect("served")
        }
    };
    let hour = Some(Duration::from_secs(3600));
    let one = |value: &'static [u8], ttl| put_request(bytes::Bytes::from_static(value), ttl);

    // Below the point: a plain value, one with a TTL, and one overwritten so
    // its version is not the first.
    cache(&members[leader], "plain", one(b"p1", None)).await;
    cache(&members[leader], "timed", one(b"t1", hour)).await;
    cache(&members[leader], "bumped", one(b"b1", None)).await;
    cache(&members[leader], "bumped", one(b"b2", None)).await;
    let mut versions = BTreeMap::new();
    for name in ["plain", "timed", "bumped"] {
        let found = cache(&members[leader], name, CacheRequest::GetVersioned).await;
        versions.insert(name, found.outcome.expect("versioned").version);
    }
    let (point, end_term) = members[leader]
        .shards
        .backup_members()
        .await
        .into_iter()
        .find(|read| read.key == sessions)
        .and_then(point_of)
        .expect("the leader gives an end");
    // After the point: a new key and an overwrite of a restored one.
    cache(&members[leader], "late", one(b"l1", None)).await;
    cache(&members[leader], "plain", one(b"p2", None)).await;

    let seed = seed_of(&members, &sessions);
    let leader_name = members[leader].name;
    let root = stop_keeping(&net, &mut members, leader_name).await;
    {
        let broker = cache_broker_of(root.path(), "sessions", 3).await;
        let storage = broker.durable_storage().cloned();
        let cut = crate::restore::restore(
            &manifest("cache", "sessions", leader_name, (point, end_term)),
            Some(leader_name),
            root.path(),
            &broker,
            storage,
        )
        .await
        .expect("restore-point");
        assert_eq!(cut, 1);
    }
    let members = restart(&net, root, leader_name, true, finalized, &placed).await;
    let (view, starts) = replan(&members, &sessions, seed, point, finalized).await;
    assert_eq!(
        view.base_last.map(|(index, _, _)| index + 1),
        Some(point),
        "{view:?}"
    );
    assert_eq!(view.first_index, LINE, "{view:?}");
    assert_eq!(view.first_offset, Some(LINE), "{view:?}");

    let next = next_epoch_of(placed, &view, finalized);
    let now = start(&members, &sessions, &next, &starts).await;
    for (name, value) in [("plain", &b"p1"[..]), ("timed", b"t1"), ("bumped", b"b2")] {
        let found = cache(&members[now], name, CacheRequest::GetVersioned).await;
        assert_eq!(found.value.as_deref(), Some(value), "{name}");
        assert_eq!(
            found.outcome.expect("versioned").version,
            versions[name],
            "{name} keeps its version"
        );
    }
    let late = cache(&members[now], "late", CacheRequest::Get).await;
    assert_eq!(late.value, None, "a write after the point came back");

    // A compare-and-set against the restored version applies, and the write
    // commits past the gap.
    let swapped = cache(
        &members[now],
        "timed",
        CacheRequest::PutIf {
            value: bytes::Bytes::from_static(b"t2"),
            ttl_ms: 3_600_000,
            condition: CacheCondition::Version(versions["timed"].expect("version")),
        },
    )
    .await;
    assert!(swapped.outcome.expect("outcome").applied);
    let status = members[now].shards.runtime.status(&sessions).expect("open");
    assert!(
        status.committed >= Some(view.first_index),
        "{status:?} committed nothing past the gap"
    );
    stop(&members).await;
}
