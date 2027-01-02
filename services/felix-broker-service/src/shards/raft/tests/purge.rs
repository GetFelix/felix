//! Purging a Raft stream shard's log below its floor (#2602). The fleet
//! gate is off in these brokers, so only a test's own calls purge.

use felix_broker::{BrokerError, StartPosition};
use felix_storage::log::Index;
use felix_storage::log::LogConfig;

use super::trim::{ATTEMPTS, publish, too_old, trim, trimmed_in_term};
use super::*;

/// The trio after `broker-b` was cut off holding `r0` and `r1`, and the
/// leader wrote `r2..=r5` and trimmed to `r4`'s offset without it.
struct CutAndTrimmed {
    net: Arc<Loopback>,
    members: Vec<Member>,
    /// `r4`'s offset.
    floor: u64,
    /// One past the trim's offset.
    tail: u64,
    /// One past the last entry `broker-b` holds.
    held: u64,
}

async fn cut_and_trimmed() -> CutAndTrimmed {
    let (net, members, leader) = trio().await;
    assert_eq!(members[leader].name, "broker-a");
    let orders = key("orders", 0);
    let lead = &members[0];
    let term = lead.shards.leading(&orders).expect("term");
    lead.broker.allow_raft_head_trims_when(|| true);
    lead.publish(term, b"r0").await;
    let held = lead.publish(term, b"r1").await + 1;
    let cut = members[1].shards.log_of(&orders).await.expect("log");
    until("broker-b holds r1", || cut.committed_offset() == held).await;
    net.cut.lock().insert(members[1].name.to_string());

    let mut floor = 0;
    let mut tail = 0;
    for payload in [b"r2", b"r3", b"r4", b"r5"] {
        tail = lead.publish(term, payload).await + 1;
        if payload == b"r4" {
            floor = tail - 1;
        }
    }
    trim(&lead.broker, &lead.engine, term, floor, tail)
        .await
        .expect("trimmed");
    for member in [&members[0], &members[2]] {
        let log = member.shards.log_of(&orders).await.expect("log");
        until("the trim applies", || {
            log.readable_base() == floor && log.committed_offset() == tail + 1
        })
        .await;
    }
    CutAndTrimmed {
        net,
        members,
        floor,
        tail: tail + 1,
        held,
    }
}

/// Purge `member`'s log below its floor, as the retention loop does.
async fn purge(member: &Member) -> Option<u64> {
    member
        .shards
        .runtime
        .purge_below_floor(&key("orders", 0))
        .await
}

/// Run purge passes on `shards` until one reports, as the retention loop
/// does. A pass reports only a purge openraft ran within its wait, and a
/// loaded device can take longer.
async fn purged_on(shards: &RaftShards) -> u64 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(at) = shards.runtime.purge_below_floor(&key("orders", 0)).await {
            return at;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no purge pass reported"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Run purge passes on `shards` until one reports `at`, and none past it. A
/// first pass can stop short: it goes by the applied entry openraft last
/// published, which can trail the commit.
async fn purged_through(shards: &RaftShards, at: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let purged = purged_on(shards).await;
        assert!(purged <= at, "purged to {purged}, past {at}");
        if purged == at {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "purged to {purged} and no further, short of {at}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// `member` answers a resume from `offset` with "too old". A read it serves
/// fails at once. Any other refusal means it cannot answer yet (a restarted
/// member still learning who leads), so it is asked again.
async fn refuses_below(member: &Member, offset: u64, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let answer = member
            .broker
            .subscribe_from("t1", "ns", "orders", 0, StartPosition::Offset(offset))
            .await;
        match answer {
            Err(BrokerError::CursorTooOld { .. }) => return,
            Ok(_) => panic!("{} {what}", member.name),
            Err(err) => {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{} never answered a resume from {offset}: {err:?}",
                    member.name
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
}

/// `member` refuses a resume below `floor` and serves `r4` and `r5` from it.
async fn serves_from(member: &Member, floor: u64) {
    refuses_below(member, floor - 1, "read below the floor").await;
    refuses_below(member, 0, "read the purged head").await;
    let records = member
        .broker
        .read_committed("t1", "ns", "orders", 0, floor, 1 << 16)
        .await
        .expect("a page from the floor");
    let payloads: Vec<_> = records
        .iter()
        .map(|record| (record.offset, record.payload.clone()))
        .collect();
    assert_eq!(
        payloads[..2],
        [
            (floor, bytes::Bytes::from_static(b"r4")),
            (floor + 1, bytes::Bytes::from_static(b"r5")),
        ],
        "{} served the wrong records from the floor",
        member.name
    );
    let resumed = member
        .broker
        .subscribe_from("t1", "ns", "orders", 0, StartPosition::Earliest)
        .await
        .expect("a resume from the start");
    assert!(
        resumed.backlog.iter().all(|record| record.offset >= floor),
        "{} served the ring below the floor",
        member.name
    );
}

/// **A member behind a purge catches up by installing a snapshot below the
/// floor.** `broker-c` purges uncapped to `floor - 1` as a follower, then
/// leads; `broker-b`, cut off before the trim, can only catch up from its
/// snapshot. It keeps the floor the snapshot carries, though it never held
/// the trim record, and serves from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_behind_a_purge_installs_the_snapshot_and_keeps_the_floor() {
    let CutAndTrimmed {
        net,
        members,
        floor,
        tail,
        ..
    } = cut_and_trimmed().await;
    let orders = key("orders", 0);
    // A follower purges uncapped.
    purged_through(&members[2].shards, floor - 1).await;

    let mut moved = replicated();
    moved.leader = "broker-c".to_string();
    // broker-b is cut off, and only an operator's move goes ahead with a voter silent.
    moved.move_reason = Some("operator".to_string());
    for member in &members {
        member.shards.take(&mut assignments([moved.clone()])).await;
    }
    until("broker-c leads", || {
        members[2].shards.leading(&orders).is_some()
    })
    .await;
    net.cut.lock().clear();

    let behind = &members[1];
    let log = behind.shards.log_of(&orders).await.expect("log");
    until("broker-b catches up", || log.committed_offset() >= tail).await;
    let carried = log
        .carried_floor()
        .expect("broker-b installed a purge snapshot");
    assert_eq!(carried.floor, floor);
    assert_eq!(carried.headers, bytes::Bytes::from_static(b"holder"));
    until("broker-b serves its term", || behind.bound() >= tail).await;
    serves_from(behind, floor).await;
    stop(&members).await;
}

/// **A follower is not read below a purge the leader already made.** A purge
/// is no log entry: each member drops its own log below a trim it applied.
/// So what holds back a follower that still has the records is the trim,
/// here past the offset-rule marker, where it takes no offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_without_the_trim_is_not_read_below_the_leaders_purge() {
    for _ in 0..ATTEMPTS {
        if no_read_below_the_leaders_purge().await {
            return;
        }
    }
    panic!("no leader kept its term through a trim");
}

async fn no_read_below_the_leaders_purge() -> bool {
    let (net, members, leader) = trio_past_the_marker().await;
    let orders = key("orders", 0);
    let term = members[leader].shards.leading(&orders).expect("term");
    let lead = &members[leader];
    let lagger = &members[(leader + 1) % members.len()];
    lead.broker.allow_raft_head_trims_when(|| true);
    let first = lead.publish(term, b"r0").await;
    lead.publish(term, b"r1").await;
    let floor = lead.publish(term, b"r2").await;
    let tail = lead.publish(term, b"r3").await + 1;
    let log = lagger.shards.log_of(&orders).await.expect("log");
    until("the lagger has the publishes", || {
        log.committed_offset() == tail
    })
    .await;

    net.starved.lock().insert(lagger.name.to_string());
    if !trimmed_in_term(lead, term, floor, tail).await {
        stop(&members).await;
        return false;
    }
    purged_on(&lead.shards).await;

    let resumed = lagger
        .broker
        .subscribe_from("t1", "ns", "orders", 0, StartPosition::Offset(first))
        .await;
    assert!(
        matches!(resumed, Err(BrokerError::NotReadable { .. })),
        "a follower served a resume below the purge: {:?}",
        resumed.map(|resumed| resumed.history)
    );
    let page = lagger
        .broker
        .read_committed("t1", "ns", "orders", 0, first, 1 << 16)
        .await;
    assert!(
        matches!(page, Err(BrokerError::NotReadable { .. })),
        "a follower served purged records: {page:?}"
    );

    net.starved.lock().clear();
    refuses_below(lagger, floor - 1, "read below the purge").await;
    stop(&members).await;
    true
}

/// **No member is read below the floor after a purge, or after a restart
/// that follows it**, leader or follower. `broker-b` was cut off before the
/// trim, so after it installs `broker-c`'s purge snapshot its floor lives
/// only in the carried-floor file; every member then restarts, so what
/// serves is read back from disk and not remembered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_member_is_read_below_the_floor_after_a_purge() {
    let CutAndTrimmed {
        net,
        mut members,
        floor,
        tail,
        ..
    } = cut_and_trimmed().await;
    let orders = key("orders", 0);
    purged_through(&members[2].shards, floor - 1).await;
    let mut moved = replicated();
    moved.leader = "broker-c".to_string();
    // broker-b is cut off, and only an operator's move goes ahead with a voter silent.
    moved.move_reason = Some("operator".to_string());
    for member in &members {
        member.shards.take(&mut assignments([moved.clone()])).await;
    }
    until("broker-c leads", || {
        members[2].shards.leading(&orders).is_some()
    })
    .await;
    net.cut.lock().clear();
    let log = members[1].shards.log_of(&orders).await.expect("log");
    until("broker-b installs the snapshot", || {
        log.committed_offset() >= tail && log.carried_floor().is_some()
    })
    .await;
    for member in &members {
        let log = member.shards.log_of(&orders).await.expect("log");
        until("the floor reaches every member", || {
            log.readable_base() == floor
        })
        .await;
        if member.name != "broker-c" {
            let purged = purge(member).await;
            assert!(
                purged.is_none_or(|at| at < floor),
                "{} purged to {purged:?}",
                member.name
            );
        }
    }
    stop(&members).await;

    let mut restarted = Vec::new();
    for Member { name, root, .. } in members.drain(..).rev() {
        net.forget(name);
        let member = Member::start_on(
            &net,
            name,
            root,
            INCARNATION,
            ConsistencyLevel::Quorum,
            FsyncMode::None,
            false,
        )
        .await;
        member.shards.take(&mut assignments([moved.clone()])).await;
        restarted.push(member);
    }
    restarted.reverse();
    served(&restarted).await;
    for member in &restarted {
        until("the member serves its term", || member.bound() >= tail).await;
        serves_from(member, floor).await;
    }
    stop(&restarted).await;
}

/// **A leader never purges past the match of a member that answers.**
/// `broker-b` is behind the trim but hears heartbeats, so the leader keeps
/// the entries it still needs, and `broker-b` catches up from the log
/// without an install.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_keeps_the_log_a_lagging_member_needs() {
    let CutAndTrimmed {
        net,
        members,
        floor,
        tail,
        held,
    } = cut_and_trimmed().await;
    // Answering heartbeats again but sent no entries: behind, not down.
    net.starved.lock().insert(members[1].name.to_string());
    let before = net.answered_by(members[1].name);
    net.cut.lock().clear();
    // Two answered heartbeats: the first is the one the leader has counted
    // by the time the second is back.
    until("broker-b answers the leader", || {
        net.answered_by(members[1].name) >= before + 2
    })
    .await;
    let purged = purged_on(&members[0].shards).await;
    assert!(
        purged < held,
        "the leader purged to {purged}, past broker-b's {held}"
    );
    net.starved.lock().clear();
    let orders = key("orders", 0);
    let log = members[1].shards.log_of(&orders).await.expect("log");
    until("broker-b catches up", || {
        log.committed_offset() >= tail && log.readable_base() == floor
    })
    .await;
    assert!(
        log.carried_floor().is_none(),
        "broker-b installed a snapshot"
    );
    stop(&members).await;
}

/// **A member that stopped answering does not keep the leader's disk.**
/// `broker-b` stays cut off past the time after which a peer counts as
/// silent, so the leader purges to `floor - 1` as a follower would. When
/// `broker-b` is back it catches up by installing the leader's snapshot and
/// serves from the floor it carries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_purges_past_a_member_that_stopped_answering() {
    let CutAndTrimmed {
        net,
        members,
        floor,
        tail,
        held,
    } = cut_and_trimmed().await;
    let orders = key("orders", 0);
    purged_past_the_cut(&members[0], floor, held).await;

    net.cut.lock().clear();
    let behind = &members[1];
    let log = behind.shards.log_of(&orders).await.expect("log");
    until("broker-b catches up", || log.committed_offset() >= tail).await;
    let carried = log
        .carried_floor()
        .expect("broker-b installed the leader's purge snapshot");
    assert_eq!(carried.floor, floor);
    assert_eq!(carried.headers, bytes::Bytes::from_static(b"holder"));
    until("broker-b serves its term", || behind.bound() >= tail).await;
    serves_from(behind, floor).await;
    stop(&members).await;
}

/// Purge `leader` until its log is purged through `floor - 1`, past the
/// `held` entries of a member that stopped answering.
async fn purged_past_the_cut(leader: &Member, floor: u64, held: u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let purged = purge(leader).await;
        if purged == Some(floor - 1) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the leader kept its log for broker-b, which is down: purged to {purged:?}, held {held}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// **A member taken for down that was only cut off loses nothing when it is
/// back.** The leader purges past `broker-b` and acks `r6` without it.
/// `broker-b` installs the snapshot, takes the log above it, then leads: it
/// serves every acked record from the floor, and its own next publish takes
/// a new offset past `r6`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_back_after_a_purge_leads_with_no_record_lost_or_offset_reused() {
    let CutAndTrimmed {
        net,
        members,
        floor,
        tail,
        held,
    } = cut_and_trimmed().await;
    let orders = key("orders", 0);
    purged_past_the_cut(&members[0], floor, held).await;
    let term = members[0].shards.leading(&orders).expect("term");
    let r6 = members[0].publish(term, b"r6").await;
    assert!(r6 >= tail, "r6 took offset {r6}, below the tail {tail}");

    net.cut.lock().clear();
    let back = &members[1];
    let log = back.shards.log_of(&orders).await.expect("log");
    until("broker-b installs the snapshot and takes r6", || {
        log.committed_offset() > r6 && log.carried_floor().is_some()
    })
    .await;
    assert_eq!(log.carried_floor().expect("carried").floor, floor);

    let mut moved = replicated();
    moved.leader = "broker-b".to_string();
    for member in &members {
        member.shards.take(&mut assignments([moved.clone()])).await;
    }
    until("broker-b leads", || back.shards.leading(&orders).is_some()).await;
    let term = back.shards.leading(&orders).expect("term");
    let r7 = back.publish(term, b"r7").await;
    assert!(r7 > r6, "r7 took offset {r7}, at or below r6's {r6}");

    serves_from(back, floor).await;
    let records = back
        .broker
        .read_committed("t1", "ns", "orders", 0, floor, 1 << 16)
        .await
        .expect("a page from the floor");
    let at = |offset: u64| {
        records
            .iter()
            .find(|record| record.offset == offset)
            .map(|record| record.payload.clone())
    };
    assert_eq!(
        at(r6),
        Some(bytes::Bytes::from_static(b"r6")),
        "r6 was lost"
    );
    assert_eq!(
        at(r7),
        Some(bytes::Bytes::from_static(b"r7")),
        "r7 was lost"
    );
    stop(&members).await;
}

/// **A member restarted after a purge serves as before.** It opens from the
/// purge snapshot and the log above it: the membership and the
/// consumer-group table come from the snapshot, the floor from the trim
/// record, and offsets go on past the tail.
#[tokio::test]
async fn a_member_restarted_after_a_purge_serves_from_its_floor() {
    use felix_broker::{CreatedBy, CreationToken, GroupEntry, GroupOp};

    let root = tempfile::tempdir().expect("tempdir");
    let orders = key("orders", 0);
    // Small segments, so the purge drops the one holding the group and only
    // the snapshot still has it.
    let small = || LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        segment_size_bytes: 512,
        ..LogConfig::default()
    };
    let (floor, tail) = {
        let broker = broker_with_config(
            root.path(),
            1,
            INCARNATION,
            ConsistencyLevel::Leader,
            small(),
        )
        .await;
        broker.allow_raft_head_trims_when(|| true);
        let shards = shards(&broker);
        lead_orders(&shards).await;
        let term = shards.leading(&orders).expect("term");
        let engine = engine(&shards);
        let raft = shards.shard_for(&orders).expect("raft engine");
        // A group, written below the purge point.
        let cre = CreationToken {
            term,
            index: 0,
            by: CreatedBy::Hydrate,
        };
        let write = GroupEntry {
            group: "billing".to_owned(),
            op: GroupOp::Advance { cre, to: 3 },
        };
        let written = raft
            .propose_group(term, 1_700_000_000, &write)
            .await
            .expect("group written");
        raft.await_commit(written, std::time::Duration::from_secs(10))
            .await
            .expect("group committed");
        const FILL: &[u8] = &[7; 200];
        for _ in 0..8 {
            publish(&broker, &engine, term, FILL).await;
        }
        let mut tail = 0;
        let mut floor = 0;
        for payload in [b"r0", b"r1", b"r2", b"r3", b"r4", b"r5"] {
            tail = publish(&broker, &engine, term, payload).await + 1;
            if payload == b"r4" {
                floor = tail - 1;
            }
        }
        trim(&broker, &engine, term, floor, tail)
            .await
            .expect("trimmed");
        let log = shards.log_of(&orders).await.expect("log");
        until("the trim applies", || log.readable_base() == floor).await;
        // A pass reports a purge once its purged id is on disk. The
        // segments go behind it, so a device that holds their removal does
        // not hold the pass or the member's Raft core (#3263).
        let held = log.hold_head_trims().await;
        let segments = log.segment_firsts();
        let early = shards.runtime.purge_below_floor(&orders).await;
        assert!(early.is_some_and(|at| at < floor), "{early:?}");
        assert_eq!(log.segment_firsts(), segments, "removed while held");
        drop(held);
        let purged = purged_on(&shards).await;
        assert!(purged < floor, "purged to {purged}");
        until("the purge drops the early segments", || {
            log.segment_firsts()
                .first()
                .is_some_and(|first| *first > Index::new(0))
        })
        .await;
        EngineShards::shutdown(&*shards).await;
        (floor, tail + 1)
    };
    let broker = broker_with_config(
        root.path(),
        1,
        INCARNATION,
        ConsistencyLevel::Leader,
        small(),
    )
    .await;
    let shards = shards(&broker);
    lead_orders(&shards).await;
    let log = shards.log_of(&orders).await.expect("log");
    until("the floor is back", || log.readable_base() == floor).await;
    let engine = engine(&shards);
    let term = shards.leading(&orders).expect("term");
    assert!(too_old(&broker, floor - 1).await, "read below the floor");
    let records = broker
        .read_committed("t1", "ns", "orders", 0, floor, 1 << 16)
        .await
        .expect("a page from the floor");
    assert_eq!(records[0].offset, floor);
    assert_eq!(records[0].payload, bytes::Bytes::from_static(b"r4"));

    let groups = shards
        .shard_for(&orders)
        .and_then(|raft| raft.groups())
        .expect("the shard's groups");
    let billing = groups.read().table().group("billing").map(|g| g.cursor);
    assert_eq!(billing, Some(3), "the group table came back");

    let next = publish(&broker, &engine, term, b"r6").await;
    assert!(next >= tail, "offset {next} given out again below {tail}");
    EngineShards::shutdown(&*shards).await;
}

/// Bytes of segment files in `log`'s directory: what the shard holds on disk.
fn segment_bytes(log: &felix_storage::raft_log::FrameStore) -> u64 {
    std::fs::read_dir(log.dir())
        .expect("the log's directory")
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().ends_with(".frames"))
        .filter_map(|entry| entry.metadata().ok())
        .map(|meta| meta.len())
        .sum()
}

/// **Retention frees the disk of every member, and a member cut off past it
/// catches up from the snapshot.** The fleet finalized `raft_stream_purge`,
/// so only the retention timer trims and purges here: no test call does.
/// `broker-b` is cut off after the first record, the leader publishes far
/// past the bound, and the timer must shrink the leader's and `broker-c`'s
/// segment files to about the bound. Back on the network, `broker-b` can
/// only catch up by installing a purge snapshot, which it does, and the
/// install leaves it holding no more than the others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_frees_every_members_disk_and_a_member_cut_off_catches_up() {
    const BOUND: u64 = 2048;
    let config = || LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        segment_size_bytes: 512,
        retention_bytes: Some(BOUND),
        retention_check_interval: Duration::from_millis(20),
        ..LogConfig::default()
    };
    let net = Arc::new(Loopback::default());
    let mut members = Vec::new();
    for name in BROKERS.iter().rev() {
        let member = Member::start_purging(&net, name, config()).await;
        members.push(member);
    }
    members.reverse();
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, replicated()).await;
    let leader = served(&members).await;
    assert_eq!(members[leader].name, "broker-a");
    let orders = key("orders", 0);
    let lead = &members[0];
    let term = lead.shards.leading(&orders).expect("term");
    let first = lead.publish(term, b"r0").await;
    let behind = members[1].shards.log_of(&orders).await.expect("log");
    until("broker-b holds r0", || behind.committed_offset() > first).await;
    net.cut.lock().insert(members[1].name.to_string());

    const FILL: &[u8] = &[7; 64];
    let mut tail = 0;
    for _ in 0..160 {
        tail = lead.publish(term, FILL).await + 1;
    }
    // The bound, the segment the purge point falls in, and the open one.
    let kept = BOUND + 2 * 512 + 256;
    for member in [&members[0], &members[2]] {
        let log = member.shards.log_of(&orders).await.expect("log");
        until("retention frees the member's disk", || {
            log.head_trim().is_some_and(|trim| trim.floor > first)
                && segment_bytes(&log) <= kept
                && log
                    .segment_firsts()
                    .first()
                    .is_some_and(|s| *s > Index::new(first))
        })
        .await;
    }

    net.cut.lock().clear();
    until("broker-b catches up", || behind.committed_offset() >= tail).await;
    let floor = behind
        .carried_floor()
        .expect("broker-b installed a purge snapshot")
        .floor;
    assert!(
        floor > first,
        "broker-b keeps the floor the snapshot carries"
    );
    until("broker-b holds about the bound", || {
        segment_bytes(&behind) <= kept
    })
    .await;
    until("broker-b serves its term", || members[1].bound() >= tail).await;
    assert!(
        too_old(&members[1].broker, first).await,
        "broker-b read r0 after a purge"
    );
    stop(&members).await;
}

/// **A trim to the tail on a switched stream shard frees the log down to the
/// empty active segment even when the trim entry and group entries follow the
/// last record; restarting after purging the trim entry preserves the floor
/// and headers, and a member that was down catches up via snapshot install.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tail_trim_and_group_entries_free_segment_and_survive_restart() {
    use felix_common::fleet::{
        FleetGate, HEAD_TRIM, RAFT_HEAD_TRIM, RAFT_SNAPSHOT_OFFSETS, RAFT_STREAM_PURGE,
    };

    let config = || LogConfig {
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        segment_size_bytes: 64 << 20,
        retention_check_interval: Duration::ZERO,
        ..LogConfig::default()
    };
    let net = Arc::new(Loopback::default());
    let mut members = Vec::new();
    for name in BROKERS.iter().rev() {
        let root = tempfile::tempdir().expect("tempdir");
        let broker = broker_with_config(
            root.path(),
            3,
            INCARNATION,
            ConsistencyLevel::Quorum,
            config(),
        )
        .await;
        broker.allow_raft_head_trims_when(|| true);
        let features = [
            HEAD_TRIM,
            RAFT_HEAD_TRIM,
            RAFT_STREAM_PURGE,
            RAFT_SNAPSHOT_OFFSETS,
        ]
        .map(|feature| feature.name());
        let fleet = Arc::new(FleetGate::seeded(features, features));
        members.push(Member::assemble(&net, name, root, broker, fleet));
    }
    members.reverse();
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, replicated()).await;
    let leader = served(&members).await;
    assert_eq!(members[leader].name, "broker-a");
    let orders = key("orders", 0);
    let lead = &members[0];
    let term = lead.shards.leading(&orders).expect("term");
    lead.broker.allow_raft_head_trims_when(|| true);

    // Ensure the offset-rule marker is present before publishing records.
    for member in &members {
        let log = member.shards.log_of(&orders).await.expect("log");
        until("offset-rule marker applied", || log.next_switched()).await;
    }

    let first = lead.publish(term, b"r0").await;
    let behind = members[1].shards.log_of(&orders).await.expect("log");
    until("broker-b holds r0", || behind.committed_offset() > first).await;
    net.cut.lock().insert(members[1].name.to_string());

    // Publish > 1 MiB of records so the active segment crosses MIN_RECLAIM_SEAL_BYTES.
    static FILL: [u8; 128 << 10] = [b'x'; 128 << 10];
    let mut tail = 0;
    for _ in 0..10 {
        tail = lead.publish(term, &FILL).await + 1;
    }
    // Trim right to the tail (`floor == tail`).
    trim(&lead.broker, &lead.engine, term, tail, tail)
        .await
        .expect("trim to tail");
    for member in [&members[0], &members[2]] {
        let log = member.shards.log_of(&orders).await.expect("log");
        until("trim to tail applied", || log.readable_base() == tail).await;
    }
    // Seal trim-covered active segments and purge through the trim entry.
    // On the leader, the first purge pass may be capped at the cut-off
    // follower's matched index until that follower ages out of `pace.live`.
    for member in [&members[0], &members[2]] {
        let log = member.shards.log_of(&orders).await.expect("log");
        assert!(log.seal_trimmed_active().await.expect("seal"));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while segment_bytes(&log) >= (64 << 10) {
            let _ = purge(member).await;
            if segment_bytes(&log) < (64 << 10) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "segment freed down to empty active segment ({} bytes remain)",
                segment_bytes(&log)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let trim_state = log.head_trim().expect("floor preserved in raft-floor");
        assert_eq!(trim_state.floor, tail);
    }

    // Group entries behind the floor at the tail: < 1 MiB does not trigger a
    // purge snapshot, while >= 1 MiB seals and frees the segment.
    use felix_broker::{CreatedBy, CreationToken, GroupEntry, GroupOp};

    let lead_log = members[0].shards.log_of(&orders).await.expect("lead log");
    let raft_shard = members[0].shards.shard_for(&orders).expect("raft shard");
    let cre = CreationToken {
        term,
        index: 0,
        by: CreatedBy::Hydrate,
    };
    let small_group = GroupEntry {
        group: "small".to_owned(),
        op: GroupOp::Advance { cre, to: tail },
    };
    let small_written = raft_shard
        .propose_group(term, 1_700_000_000, &small_group)
        .await
        .expect("small group write");
    raft_shard
        .await_commit(small_written, Duration::from_secs(10))
        .await
        .expect("small group committed");
    let small_idx = small_written.index.expect("small group index");
    for member in [&members[0], &members[2]] {
        let log = member.shards.log_of(&orders).await.expect("log");
        let groups = member
            .shards
            .shard_for(&orders)
            .and_then(|raft| raft.groups())
            .expect("shard groups");
        until("small group write applied", || {
            log.next_position().0 > Index::new(small_idx)
                && groups.read().table().group("small").is_some()
        })
        .await;
    }
    assert!(
        !lead_log
            .seal_trimmed_active()
            .await
            .expect("no seal < 1 MiB"),
        "< 1 MiB of group entries must not seal"
    );
    assert_eq!(
        purge(&members[0]).await,
        None,
        "< 1 MiB of group entries must not trigger a purge snapshot"
    );
    let big_name = "G".repeat(128 << 10);
    let mut last_group = small_written;
    for i in 0..9u64 {
        let entry = GroupEntry {
            group: format!("{big_name}-{i}"),
            op: GroupOp::Advance { cre, to: tail },
        };
        last_group = raft_shard
            .propose_group(term, 1_700_000_001 + i, &entry)
            .await
            .expect("big group write");
        raft_shard
            .await_commit(last_group, Duration::from_secs(10))
            .await
            .expect("big group committed");
    }
    let last_group_idx = last_group.index.expect("big group index");
    for member in [&members[0], &members[2]] {
        let log = member.shards.log_of(&orders).await.expect("log");
        until("big group writes applied", || {
            log.next_position().0 > Index::new(last_group_idx)
        })
        .await;
        assert!(
            log.seal_trimmed_active()
                .await
                .expect("seal >= 1 MiB group entries")
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        while segment_bytes(&log) >= (64 << 10) {
            let _ = purge(member).await;
            if segment_bytes(&log) < (64 << 10) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "group entry segment freed ({} bytes remain)",
                segment_bytes(&log)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // Reconnect broker-b and verify it catches up via snapshot install.
    net.cut.lock().clear();
    until("broker-b catches up", || behind.readable_base() >= tail).await;
    assert!(
        behind.carried_floor().is_some_and(|c| c.floor == tail),
        "broker-b must preserve carried floor after catching up"
    );
    assert!(too_old(&members[1].broker, first).await);
    stop(&members).await;
}
