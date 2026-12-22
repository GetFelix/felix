//! Head trims against an atomic commit whose publisher got no answer: across
//! a change of leader, and when the publisher stopped waiting.

use bytes::Bytes;
use felix_broker::{BrokerError, ProposedPublish};
use felix_replication::engine::CommitError;
use felix_replication::raft::AckAt;
use felix_storage::log::AppendOnlyLog;

use super::super::retention::{COMMIT_UNSETTLED, Pass};
use super::trim::trim;
use super::*;

/// Enough of these make retention cut again.
const FILL: &[u8] = &[7; 64];

/// Three brokers whose retention keeps about 2 KiB of 512-byte segments and
/// runs only when a test calls it, with `broker-a` leading.
async fn bounded_trio() -> (Arc<Loopback>, Vec<Member>, u64) {
    let net = Arc::new(Loopback::default());
    let mut members = Vec::new();
    for name in BROKERS {
        let config = LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            segment_size_bytes: 512,
            retention_bytes: Some(2048),
            retention_check_interval: Duration::from_secs(3600),
            ..LogConfig::default()
        };
        members.push(Member::start_purging(&net, name, config).await);
    }
    let all: Vec<_> = members.iter().map(|member| &member.shards).collect();
    form_on(&all, replicated()).await;
    until("broker-a leads", || {
        members[0].shards.leading(&key("orders", 0)).is_some()
    })
    .await;
    let term = term_of(&members[0]);
    fill(&members[0], term).await;
    (net, members, term)
}

fn term_of(member: &Member) -> u64 {
    member.shards.leading(&key("orders", 0)).expect("leading")
}

async fn fill(member: &Member, term: u64) {
    for _ in 0..48 {
        member.publish(term, FILL).await;
    }
    // Answered on a written majority, so the last may not have committed.
    let tail = tail_of(member).await;
    until("the fill commits", || member.bound() >= tail).await;
}

async fn log_of(member: &Member) -> felix_storage::raft_log::FrameStore {
    let log = member.shards.log_of(&key("orders", 0)).await;
    log.expect("log")
}

async fn tail_of(member: &Member) -> u64 {
    log_of(member).await.tail_offset().await.expect("tail")
}

/// Hand `member`'s group a commit, answered within `timeout`.
async fn commit(
    member: &Member,
    term: u64,
    expected: Option<u64>,
    timeout: Duration,
) -> ProposedPublish<CommitError> {
    let handle = member
        .broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");
    member
        .shards
        .shard_for(&key("orders", 0))
        .expect("a member")
        .commit_at(
            &member.broker,
            &handle,
            Some(term),
            Bytes::from_static(b"event"),
            Vec::new(),
            None,
            expected,
            AckAt::Written,
            timeout,
        )
        .expect("proposed")
}

/// A client's trim of one more record, and a retention pass.
async fn trims(member: &Member) -> (Result<u64, String>, Pass) {
    let log = log_of(member).await;
    let (before, tail) = (log.readable_base() + 1, tail_of(member).await);
    let trimmed = trim(
        &member.broker,
        &member.engine,
        term_of(member),
        before,
        tail,
    )
    .await;
    let handle = member
        .broker
        .resolve_stream_handle("t1", "ns", "orders", 0)
        .await
        .expect("handle");
    let pass = member
        .shards
        .enforce_retention(&key("orders", 0), &log, &handle)
        .await;
    (trimmed.map(|outcome| outcome.oldest), pass)
}

/// Both are refused, retention for the reason `why`, and the floor stays.
async fn refuses(member: &Member, why: &str, when: &str) {
    let floor = log_of(member).await.readable_base();
    let (trimmed, pass) = trims(member).await;
    let refused = BrokerError::TrimOnCommitStream.to_string();
    assert_eq!(trimmed, Err(refused), "{} {when}", member.name);
    assert_eq!(
        pass,
        Pass::Refused(why.to_string()),
        "{} {when}",
        member.name
    );
    assert_eq!(log_of(member).await.readable_base(), floor, "{when}");
}

async fn refuses_for_good(member: &Member, when: &str) {
    refuses(member, &BrokerError::TrimOnCommitStream.to_string(), when).await;
}

async fn takes(member: &Member, when: &str) {
    let (trimmed, pass) = trims(member).await;
    assert!(
        trimmed.is_ok() && matches!(pass, Pass::Trimmed(_)),
        "{} {when}: a client's trim: {trimmed:?}, retention: {pass:?}",
        member.name
    );
}

/// Whether `member`'s log holds a commit record.
async fn holds_commit(member: &Member) -> bool {
    let log = log_of(member).await;
    let (mut next, tail) = (log.readable_base(), tail_of(member).await);
    while next < tail {
        let read = felix_storage::log::ReadRange {
            start: next,
            max_bytes: 1 << 20,
        };
        let page = log.read_range(read).await.expect("read");
        if page.records.iter().any(|record| record.mark.is_commit()) {
            return true;
        }
        match page.records.last() {
            Some(last) => next = last.offset + 1,
            None => return false,
        }
    }
    false
}

/// `broker-a` is cut off with a commit written and unanswered, on the
/// followers' logs too when `survives`. Another member leads, then
/// `broker-a` does again.
async fn deposed_with_a_commit_unanswered(survives: bool) {
    let (net, members, term) = bounded_trio().await;
    let old = &members[0];
    let followers = [members[1].name, members[2].name].map(String::from);
    let hold = if survives { &net.unheard } else { &net.starved };
    hold.lock().extend(followers);
    let orders = key("orders", 0);
    let before = written(&old.shards, &orders);
    let proposed = commit(old, term, None, Duration::from_secs(60)).await;
    let unanswered = tokio::spawn(proposed.complete());
    for member in &members[..if survives { 3 } else { 1 }] {
        until("the commit is written", || {
            written(&member.shards, &orders) > before
        })
        .await;
    }
    refuses(old, COMMIT_UNSETTLED, "with the commit in flight").await;
    assert!(!unanswered.is_finished(), "the commit was answered");
    isolate(&net, old.name);
    net.unheard.lock().clear();
    net.starved.lock().clear();

    let mut next = None;
    until("another member leads", || {
        next = (1..3).find(|at| members[*at].shards.leading(&orders).is_some());
        next.is_some()
    })
    .await;
    let new = &members[next.expect("a leader")];
    fill(new, term_of(new)).await;
    assert_eq!(holds_commit(new).await, survives, "on the new leader");
    match survives {
        true => refuses_for_good(new, "with the commit in its log").await,
        false => takes(new, "without the commit").await,
    }

    net.cut.lock().clear();
    net.muted.lock().clear();
    // Placement still names broker-a, so the group hands it the leadership.
    until("broker-a leads again", || {
        old.shards.leading(&orders).is_some_and(|now| now > term)
    })
    .await;
    fill(old, term_of(old)).await;
    assert_eq!(holds_commit(old).await, survives, "on the old leader");
    match survives {
        true => refuses_for_good(old, "leading again with the commit").await,
        false => takes(old, "leading again with its commit cut").await,
    }
    unanswered.abort();
    stop(&members).await;
}

/// **A commit its leader never answered refuses trims on every later leader
/// that holds it.** The new leader never proposed it, and the old one never
/// learned that it landed: each finds it in its log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_that_outlives_its_leader_refuses_trims_on_the_next_and_the_old_one() {
    deposed_with_a_commit_unanswered(true).await;
}

/// **A commit cut with its leader's log leaves trims allowed**, on the new
/// leader, which never had it, and on the old one once it leads again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_cut_at_a_leader_change_leaves_trims_allowed() {
    deposed_with_a_commit_unanswered(false).await;
}

/// **A commit whose publisher stopped waiting still refuses trims**, whether
/// it timed out or went away: the commit can land, and here it does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_nobody_waits_for_refuses_trims_before_and_after_it_lands() {
    for dropped in [false, true] {
        let (net, members, term) = bounded_trio().await;
        let lead = &members[0];
        let followers = [members[1].name, members[2].name].map(String::from);
        net.starved.lock().extend(followers);
        let at = tail_of(lead).await;
        let proposed = commit(lead, term, None, Duration::from_millis(300)).await;
        if dropped {
            drop(proposed);
        } else {
            let answer = proposed.complete().await;
            assert!(
                matches!(answer, Err(CommitError::TimedOut { .. })),
                "{answer:?}"
            );
        }
        refuses(lead, COMMIT_UNSETTLED, "with nobody waiting").await;

        net.starved.lock().clear();
        until("the commit lands", || lead.bound() > at).await;
        assert!(holds_commit(lead).await);
        refuses_for_good(lead, "once the commit landed").await;
        stop(&members).await;
    }
}

/// **A commit off its offset whose publisher timed out leaves trims allowed
/// once it is settled.** Its refusal waits for the record that took its
/// offset to commit, and trims are refused until then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_commit_nobody_waits_for_leaves_trims_allowed_once_settled() {
    let (net, members, term) = bounded_trio().await;
    let lead = &members[0];
    let followers = [members[1].name, members[2].name].map(String::from);
    net.starved.lock().extend(followers);
    let at = tail_of(lead).await;
    let ahead = lead.publish_within(term, b"ahead", Duration::from_millis(100));
    assert_eq!(ahead.await, None, "committed on the leader alone");
    assert_eq!(tail_of(lead).await, at + 1);
    let missed = commit(lead, term, Some(at), Duration::from_secs(1)).await;
    let missed = missed.complete().await;
    assert!(
        matches!(missed, Err(CommitError::NotAppended { .. })),
        "{missed:?}"
    );
    refuses(lead, COMMIT_UNSETTLED, "before the refusal settled").await;

    net.starved.lock().clear();
    let handle = lead.broker.resolve_stream_handle("t1", "ns", "orders", 0);
    let handle = handle.await.expect("handle");
    until("the record ahead commits", || lead.bound() > at).await;
    // The refusal settles right behind it.
    fill(lead, term).await;
    assert!(!handle.holds_commit());
    takes(lead, "once the commit was refused").await;
    stop(&members).await;
}
