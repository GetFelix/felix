//! The Raft group reader against a fake consensus. Entries apply when a
//! proposer waits for them or a read index covers them, so a test decides
//! what the table holds at each step; knobs stall commits, lag the read
//! index, and move the term between calls.

use std::collections::VecDeque;

use bytes::Bytes;
use felix_storage::log::{FsyncMode, LogConfig};

use super::*;
use crate::durable::{DurableStorage, StreamLog};
use crate::error::NotReadable;
use crate::queue::Folded;

const G: &str = "workers";
const OTHER: &str = "audit";
const VIS: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Fake {
    groups: Arc<RwLock<ShardGroups>>,
    state: parking_lot::Mutex<FakeState>,
    /// While closed, every wait for an entry blocks.
    closed: std::sync::atomic::AtomicBool,
    opened: tokio::sync::Notify,
    /// While set, a read index blocks until it is cleared and `opened`
    /// is notified, as one that cannot reach a majority.
    reads_held: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct FakeState {
    /// Terms after [`TERM`] this shard has been through.
    terms_passed: u64,
    next_index: u64,
    /// Proposed, not yet applied.
    pending: VecDeque<(Proposed, GroupEntry)>,
    /// Truncated by a new term's leader: never applied.
    lost: Vec<Proposed>,
    /// Committed by another proposer just before the next proposal.
    inject: Vec<GroupEntry>,
    /// Injected entries wait to apply with the proposal after them.
    defer_inject: bool,
    /// Nothing commits: waits for an entry time out, and a read index
    /// covers nothing pending.
    stalled: bool,
    /// `fresh` applies nothing pending, as a read index taken before those
    /// entries committed.
    lag_reads: bool,
    /// The term moves on just before the next proposal.
    new_term_before_propose: bool,
    /// The term moves on just after the next proposal.
    new_term_after_propose: bool,
    /// From just after the next proposal, a wait for an entry not yet
    /// applied blocks until `closed` opens; one already applied answers.
    close_after_propose: bool,
    /// `closed` blocks only waits for entries not yet applied.
    pending_only: bool,
    /// Entries fold under this term instead of the one they were proposed in.
    fold_term: Option<u64>,
    /// Read-index rounds taken: calls to `fresh`.
    read_rounds: u64,
    /// Waits for this leader's own applies with no round: calls to
    /// `caught_up`.
    caught_up: u64,
    /// `leading` reports this term, as a deposed leader that has not heard
    /// of its successor would.
    stale_leading: Option<u64>,
    /// The read index is refused, as a deposed leader's finds the newer term.
    refuse_reads: bool,
    /// The next proposal is refused while this member still leads, as
    /// openraft refuses one it provably did not append.
    refuse_next: bool,
    /// The next proposal fails with an unknown outcome, as one that may
    /// still commit.
    unsettle_next: bool,
    /// The entries of each proposal, in the order proposed.
    proposals: Vec<Vec<GroupOp>>,
    applied: Vec<(GroupEntry, Folded)>,
}

const TERM: u64 = 1;

impl FakeState {
    fn term(&self) -> u64 {
        TERM + self.terms_passed
    }

    /// A new leader: what this one proposed and did not apply is truncated.
    fn new_term(&mut self) {
        self.terms_passed += 1;
        let lost: Vec<Proposed> = self.pending.drain(..).map(|(at, _)| at).collect();
        self.lost.extend(lost);
    }
}

impl Fake {
    fn apply_through(&self, state: &mut FakeState, index: u64) {
        while state
            .pending
            .front()
            .is_some_and(|(at, _)| at.index <= index)
        {
            let (at, entry) = state.pending.pop_front().expect("front");
            let term = state.fold_term.unwrap_or(at.term);
            let folded = self.groups.write().apply(term, at.index, &entry);
            state.applied.push((entry, folded));
        }
    }

    fn flush(&self) {
        let mut state = self.state.lock();
        self.apply_through(&mut state, u64::MAX);
    }

    fn new_term(&self) {
        self.state.lock().new_term();
    }

    fn written(&self) -> Vec<GroupOp> {
        self.state
            .lock()
            .applied
            .iter()
            .filter(|(_, folded)| *folded == Folded::Applied)
            .map(|(entry, _)| entry.op.clone())
            .collect()
    }
}

impl GroupConsensus for Fake {
    async fn fresh(&self, _key: &GroupKey, _deadline: Instant) -> Result<FreshGroups> {
        self.state.lock().read_rounds += 1;
        loop {
            let opened = self.opened.notified();
            if !self.reads_held.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            opened.await;
        }
        let mut state = self.state.lock();
        if state.refuse_reads {
            return Err(BrokerError::StateNotReadable(NotReadable::Refused));
        }
        if !state.stalled && !state.lag_reads {
            self.apply_through(&mut state, u64::MAX);
        }
        Ok(FreshGroups {
            term: state.term(),
            groups: Arc::clone(&self.groups),
        })
    }

    fn folded(&self, _key: &GroupKey) -> Option<Arc<RwLock<ShardGroups>>> {
        Some(Arc::clone(&self.groups))
    }

    fn leading(&self, _key: &GroupKey) -> Option<FreshGroups> {
        let state = self.state.lock();
        Some(FreshGroups {
            term: state.stale_leading.unwrap_or_else(|| state.term()),
            groups: Arc::clone(&self.groups),
        })
    }

    async fn caught_up(&self, _key: &GroupKey, term: u64, _deadline: Instant) -> Result<()> {
        let mut state = self.state.lock();
        state.caught_up += 1;
        if term != state.stale_leading.unwrap_or_else(|| state.term()) {
            return Err(BrokerError::StateNotReadable(NotReadable::Refused));
        }
        Ok(())
    }

    async fn propose(
        &self,
        _key: &GroupKey,
        term: u64,
        entries: &[GroupEntry],
    ) -> Result<Proposed> {
        assert!(!entries.is_empty(), "an empty proposal");
        let mut state = self.state.lock();
        if std::mem::take(&mut state.new_term_before_propose) {
            state.new_term();
        }
        if std::mem::take(&mut state.unsettle_next) {
            return Err(BrokerError::WriteUnsettled {
                timed_out: false,
                detail: "test".into(),
            });
        }
        if term != state.term() || std::mem::take(&mut state.refuse_next) {
            return Err(BrokerError::StateNotReadable(NotReadable::Refused));
        }
        for injected in std::mem::take(&mut state.inject) {
            state.next_index += 1;
            let at = Proposed {
                term: state.term(),
                index: state.next_index,
                end: state.next_index + 1,
            };
            state.pending.push_back((at, injected));
            if !state.defer_inject {
                self.apply_through(&mut state, at.index);
            }
        }
        let mut proposed = None;
        for entry in entries {
            state.next_index += 1;
            let at = Proposed {
                term: state.term(),
                index: state.next_index,
                end: state.next_index + 1,
            };
            state.pending.push_back((at, entry.clone()));
            proposed = Some(at);
        }
        let ops = entries.iter().map(|entry| entry.op.clone()).collect();
        state.proposals.push(ops);
        let proposed = proposed.expect("not empty");
        if std::mem::take(&mut state.new_term_after_propose) {
            state.new_term();
        }
        if std::mem::take(&mut state.close_after_propose) {
            state.pending_only = true;
            self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(proposed)
    }

    async fn applied(&self, _key: &GroupKey, proposed: Proposed, _deadline: Instant) -> Result<()> {
        loop {
            let opened = self.opened.notified();
            if !self.closed.load(std::sync::atomic::Ordering::SeqCst) {
                break;
            }
            if self.state.lock().pending_only
                && self.groups.read().table().applied() >= proposed.index
            {
                break;
            }
            opened.await;
        }
        let mut state = self.state.lock();
        if state.lost.contains(&proposed) {
            return Err(BrokerError::StateNotReadable(NotReadable::Refused));
        }
        if state.stalled && self.groups.read().table().applied() < proposed.index {
            return Err(BrokerError::ProposalsStalled {
                waited: Duration::ZERO,
            });
        }
        self.apply_through(&mut state, proposed.index);
        Ok(())
    }
}

struct Fixture {
    _dir: tempfile::TempDir,
    log: StreamLog,
    groups: RaftGroups<Fake>,
}

fn fixture(max_attempts: u32) -> Fixture {
    let dir = tempfile::tempdir().expect("tempdir");
    let config = LogConfig {
        segment_size_bytes: 64 * 1024,
        index_spacing_bytes: 256,
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        ..LogConfig::default()
    };
    let storage = DurableStorage::open(dir.path().join("streams"), config).expect("storage");
    let log = storage.open_stream("t", "ns", "s", 0).expect("log");
    Fixture {
        _dir: dir,
        log,
        groups: RaftGroups::new(Fake::default(), VIS, max_attempts),
    }
}

fn key(group: &str) -> GroupKey {
    GroupKey {
        tenant_id: "t".into(),
        namespace: "ns".into(),
        stream: "s".into(),
        shard: 0,
        group: group.into(),
    }
}

fn later() -> Instant {
    Instant::now() + Duration::from_secs(5)
}

async fn publish(log: &StreamLog, n: usize) {
    let records: Vec<Bytes> = (0..n).map(|i| Bytes::from(format!("r{i}"))).collect();
    log.append(&records).await.expect("append");
}

impl Fixture {
    async fn poll(&self, group: &str, max: usize) -> Result<Vec<u64>> {
        let claimed = self
            .groups
            .poll_below(
                &key(group),
                &self.log,
                || Ok(u64::MAX),
                max,
                Instant::now(),
                None,
                None,
                DEFAULT_CLAIMS,
                later(),
            )
            .await?;
        Ok(claimed.iter().map(|c| c.offset).collect())
    }

    /// The records a default poll claims, with what each carries.
    async fn claim(&self, max: usize) -> Vec<Claimed> {
        self.groups
            .poll_below(
                &key(G),
                &self.log,
                || Ok(u64::MAX),
                max,
                Instant::now(),
                None,
                None,
                DEFAULT_CLAIMS,
                later(),
            )
            .await
            .expect("poll")
    }

    /// Poll for a client whose new groups get `new_claims`.
    async fn poll_creating(
        &self,
        group: &str,
        max: usize,
        new_claims: ClaimsSetting,
    ) -> Result<Vec<u64>> {
        let claimed = self
            .groups
            .poll_below(
                &key(group),
                &self.log,
                || Ok(u64::MAX),
                max,
                Instant::now(),
                None,
                None,
                new_claims,
                later(),
            )
            .await?;
        Ok(claimed.iter().map(|c| c.offset).collect())
    }

    /// Poll at `now` as `consumer`, returning `(offset, attempts)`.
    async fn poll_as(
        &self,
        max: usize,
        now: Instant,
        consumer: &GroupConsumer,
    ) -> Result<Vec<(u64, u32)>> {
        let claimed = self
            .groups
            .poll_below(
                &key(G),
                &self.log,
                || Ok(u64::MAX),
                max,
                now,
                Some(consumer),
                None,
                DEFAULT_CLAIMS,
                later(),
            )
            .await?;
        Ok(claimed.iter().map(|c| (c.offset, c.attempts)).collect())
    }

    fn fake(&self) -> &Fake {
        self.groups.consensus()
    }

    /// Set `group` to write every claim, as a group configured `durable`.
    async fn durable(&self, group: &str) {
        let set = self
            .groups
            .configure(&key(group), ClaimsSetting::Durable, later(), || Ok(()))
            .await
            .expect("configure");
        assert_eq!(set, ClaimsSetting::Durable);
    }

    fn set(&self, change: impl FnOnce(&mut FakeState)) {
        change(&mut self.fake().state.lock());
    }

    fn dead(&self, group: &str) -> Vec<u64> {
        self.fake()
            .groups
            .read()
            .table()
            .group(group)
            .map(|s| s.dead.iter().copied().collect())
            .unwrap_or_default()
    }

    fn cursor(&self, group: &str) -> Option<u64> {
        self.fake()
            .groups
            .read()
            .table()
            .group(group)
            .map(|s| s.cursor)
    }
}

/// Each claim names the term the poll was served in, which is how the
/// history checker tells two holders of one record in one term from two in
/// different terms.
#[tokio::test]
async fn a_claim_carries_the_term_it_was_served_in() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    let first = fx.claim(1).await;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].term, Some(TERM));
    fx.fake().new_term();
    let second = fx.claim(1).await;
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].term, Some(TERM + 1));
}

/// M1: a run of records that are not data is settled in the tracker alone,
/// in one poll, and no advance is proposed for it.
#[tokio::test]
async fn skipped_records_propose_nothing() {
    let fx = fixture(5);
    for generation in 2..52 {
        fx.log
            .append_generation_start_for_tests(generation)
            .await
            .expect("start");
    }
    publish(&fx.log, 1).await;
    fx.groups
        .seek(&key(G), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![50]);
    let written = fx.fake().written();
    assert_eq!(
        written[0],
        GroupOp::Seek {
            to: 0,
            if_new: false
        }
    );
    assert!(
        written[1..].is_empty(),
        "skipping fifty generation starts proposed an entry: {written:?}"
    );
    fx.groups.ack(&key(G), 50, later()).await.expect("ack");
    assert_eq!(
        fx.cursor(G),
        Some(51),
        "the advance over a data record covers the run"
    );
}

/// Req (a): an ack is answered only once its advance is in the table.
#[tokio::test]
async fn an_ack_answers_after_its_advance_applies() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(1));
}

/// Req (b) and the refresh on drop: a seek another proposer committed
/// before this ack's advance drops it. The fold forgets the tracker, the ack
/// is answered lapsed, and the next poll hydrates at the seek and redelivers.
#[tokio::test]
async fn a_dropped_advance_retires_the_tracker() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    fx.groups
        .seek(&key(G), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    fx.fake().state.lock().inject.push(GroupEntry {
        group: G.into(),
        op: GroupOp::Seek {
            to: 0,
            if_new: false,
        },
    });
    let acked = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        matches!(acked, Err(BrokerError::GroupClaimLapsed { offset: 0 })),
        "a dropped advance was answered {acked:?}"
    );
    assert_eq!(fx.cursor(G), Some(0));
    assert_eq!(
        fx.poll(G, 1).await.expect("poll"),
        vec![0],
        "not hydrated past the seek"
    );
}

/// Req (c), Round 5: a delete of another group does not void a new group's
/// claims, because the new group's creation committed at its first hand-out.
#[tokio::test]
async fn a_delete_elsewhere_keeps_a_new_groups_claims() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    fx.groups
        .seek(&key(OTHER), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("other");
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    assert!(
        fx.groups
            .delete(&key(OTHER), later())
            .await
            .expect("delete")
    );
    for offset in 0..3 {
        fx.groups.ack(&key(G), offset, later()).await.expect("ack");
    }
    assert_eq!(
        fx.cursor(G),
        Some(3),
        "the delete of another group voided this one's acks"
    );
}

/// Req (d): a record out of attempts is listed before the advance over it.
#[tokio::test]
async fn a_dead_letter_is_written_before_the_advance_over_it() {
    let fx = fixture(1);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![1]);
    let ops = fx.fake().written();
    let dead = ops
        .iter()
        .position(|op| matches!(op, GroupOp::DeadLetter { offset: 0, .. }))
        .expect("dead letter written");
    let advance = ops
        .iter()
        .position(|op| matches!(op, GroupOp::Advance { to, .. } if *to > 0))
        .expect("advance written");
    assert!(
        dead < advance,
        "advance over 0 before its dead letter: {ops:?}"
    );
    assert_eq!(
        fx.groups
            .dead_letters(&key(G), later())
            .await
            .expect("dead"),
        vec![0]
    );
}

/// An ack of a dead letter is refused and leaves it listed: answered OK, a
/// redrive would hand out a record the consumer was told is settled (#3595).
/// A duplicate ack of a settled record is still answered OK.
#[tokio::test]
async fn an_ack_of_a_dead_letter_is_refused() {
    let fx = fixture(1);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![1]);
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    assert_eq!(fx.dead(G), vec![0]);
    assert!(matches!(
        fx.groups.ack(&key(G), 0, later()).await,
        Err(BrokerError::GroupClaimLapsed { offset: 0 })
    ));
    assert_eq!(fx.dead(G), vec![0], "an ack dropped a dead letter");
    fx.groups
        .ack(&key(G), 1, later())
        .await
        .expect("duplicate ack");
    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
}

/// Req (e): a redrive whose wait timed out is applied before a tracker
/// hydrated afresh in the same term reads the table, so the redriven record
/// is owed rather than lost.
#[tokio::test]
async fn an_unanswered_write_is_awaited_before_hydrate() {
    let fx = fixture(1);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![1]);
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    fx.set(|s| {
        s.stalled = true;
        s.lag_reads = true;
    });
    let redriven = fx.groups.redrive(&key(G), 0, later()).await;
    assert!(
        redriven.is_err(),
        "the stalled redrive answered {redriven:?}"
    );
    // The tracker that owes the record is gone; the next one comes from the
    // table, and only the wait for the last proposal applies the redrive.
    fx.groups.evict(|_, _, _| true);
    assert_eq!(fx.groups.tracked(), 0);
    fx.set(|s| s.stalled = false);
    assert_eq!(
        fx.poll(G, 1).await.expect("poll"),
        vec![0],
        "the redriven record went unowed"
    );
    fx.fake().flush();
}

/// A discard whose wait gave up keeps the tracker: its standing claims are
/// not handed out again.
#[tokio::test]
async fn a_timed_out_discard_keeps_the_tracker() {
    let fx = fixture(1);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![1]);
    assert_eq!(fx.dead(G), vec![0]);
    fx.set(|s| s.stalled = true);
    assert!(fx.groups.discard(&key(G), 0, later()).await.is_err());
    fx.set(|s| s.stalled = false);
    assert_eq!(
        fx.poll(G, 1).await.expect("poll"),
        vec![2],
        "a standing claim was handed out again"
    );
}

/// A dead letter above the cursor stays settled across a leader change that
/// came before the advance over it.
#[tokio::test]
async fn a_dead_letter_above_the_cursor_is_not_redelivered() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    assert!(
        fx.groups
            .dead_letter(&key(G), 1, later())
            .await
            .expect("dead letter")
    );
    assert_eq!(fx.dead(G), vec![1]);
    assert_eq!(fx.cursor(G), Some(0));
    fx.fake().new_term();
    // 0 is still claimed by the consumer it went to.
    assert_eq!(
        fx.poll(G, 2).await.expect("poll"),
        Vec::<u64>::new(),
        "the dead letter was delivered again"
    );
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(2));
}

/// A seek back over a dead letter delivers it again after a leader change:
/// the seek's fold clears it, so the rebuilt tracker does not settle it.
#[tokio::test]
async fn a_seek_back_over_a_dead_letter_delivers_it_again_after_a_leader_change() {
    let fx = fixture(5);
    publish(&fx.log, 10).await;
    assert_eq!(fx.poll(G, 10).await.expect("poll").len(), 10);
    assert!(
        fx.groups
            .dead_letter(&key(G), 5, later())
            .await
            .expect("dead letter")
    );
    for offset in (0..10).filter(|&offset| offset != 5) {
        fx.groups.ack(&key(G), offset, later()).await.expect("ack");
    }
    assert_eq!(fx.cursor(G), Some(10));
    fx.groups
        .seek(&key(G), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");
    fx.fake().new_term();
    assert_eq!(
        fx.poll(G, 10).await.expect("poll"),
        (0..10).collect::<Vec<_>>()
    );
    assert!(fx.dead(G).is_empty());
}

/// R3-2: `if_new` on a group the table holds proposes nothing.
#[tokio::test]
async fn if_new_on_an_existing_group_proposes_nothing() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    let before = fx.fake().written().len();
    let seek = fx
        .groups
        .seek(&key(G), 2, true, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");
    assert_eq!(
        seek,
        Seek {
            offset: 1,
            moved: false
        }
    );
    assert_eq!(fx.fake().written().len(), before);
    // A leader with no tracker for the group answers from the table alone.
    let applied = fx.fake().groups.read().table().applied();
    let successor = RaftGroups::new(
        Fake {
            groups: Arc::clone(&fx.fake().groups),
            state: parking_lot::Mutex::new(FakeState {
                next_index: applied,
                ..FakeState::default()
            }),
            ..Fake::default()
        },
        VIS,
        5,
    );
    let seek = successor
        .seek(&key(G), 2, true, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");
    assert_eq!(
        seek,
        Seek {
            offset: 1,
            moved: false
        }
    );
    assert!(successor.consensus().written().is_empty());
    let seek = fx
        .groups
        .seek(&key(OTHER), 2, true, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("new");
    assert_eq!(
        seek,
        Seek {
            offset: 2,
            moved: true
        }
    );
}

/// A late ack from a holder of a deleted incarnation is refused by the
/// re-created group, so the record it names is still delivered.
#[tokio::test]
async fn a_stale_ack_after_delete_skips_nothing() {
    let fx = fixture(5);
    publish(&fx.log, 4).await;
    assert_eq!(fx.poll(G, 4).await.expect("poll"), vec![0, 1, 2, 3]);
    assert!(fx.groups.delete(&key(G), later()).await.expect("delete"));
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    let acked = fx.groups.ack(&key(G), 2, later()).await;
    assert!(
        matches!(
            acked,
            Err(BrokerError::GroupOffsetNotHandedOut { offset: 2, .. })
        ),
        "a stale ack was taken: {acked:?}"
    );
    assert_eq!(
        fx.poll(G, 4).await.expect("poll"),
        vec![1, 2, 3],
        "the stale ack skipped a record"
    );
}

/// A decision read in one term is not proposed in the next: the proposal
/// is refused and nothing applies.
#[tokio::test]
async fn a_term_change_before_propose_refuses_the_write() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    let before = fx.fake().written().len();
    fx.set(|s| s.new_term_before_propose = true);
    let acked = fx.groups.ack(&key(G), 0, later()).await;
    assert!(acked.is_err(), "an old term's advance answered {acked:?}");
    assert_eq!(
        fx.fake().written().len(),
        before,
        "an old term's write applied"
    );
    assert_eq!(fx.cursor(G), Some(0));
    // The claims were written, so the next term's tracker holds them.
    assert_eq!(fx.poll(G, 3).await.expect("poll"), Vec::<u64>::new());
}

/// An entry lost to a term change after it was proposed answers an error,
/// and the next term's operation serves a fresh tracker.
#[tokio::test]
async fn a_term_change_after_propose_retires_the_tracker() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.set(|s| s.new_term_after_propose = true);
    let acked = fx.groups.ack(&key(G), 0, later()).await;
    assert!(acked.is_err(), "a truncated advance answered {acked:?}");
    assert_eq!(fx.cursor(G), Some(0));
    // A fresh tracker: the truncated ack did not settle 0, and the claims
    // written before it still stand.
    assert_eq!(
        fx.poll(G, 3).await.expect("poll"),
        Vec::<u64>::new(),
        "the old term's tracker served the new term"
    );
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(1));
}

/// `ready` does not wait for an older term's entry: it is under the read
/// index or never applies.
#[tokio::test]
async fn an_old_terms_entry_is_not_awaited() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.set(|s| s.stalled = true);
    assert!(fx.groups.ack(&key(G), 0, later()).await.is_err());
    fx.fake().new_term();
    fx.set(|s| s.stalled = false);
    // Served at all, so the old term's entry was not awaited; the claims
    // from before it stand.
    assert_eq!(fx.poll(G, 3).await.expect("poll"), Vec::<u64>::new());
}

/// A write whose wait gave up keeps its tracker. When the entry commits
/// after all, standing claims are not handed out again.
#[tokio::test]
async fn a_timed_out_write_keeps_the_tracker() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.set(|s| {
        s.stalled = true;
        s.lag_reads = true;
    });
    assert!(fx.groups.ack(&key(G), 0, later()).await.is_err());
    fx.set(|s| s.stalled = false);
    assert_eq!(
        fx.poll(G, 3).await.expect("poll"),
        Vec::<u64>::new(),
        "standing claims were handed out again"
    );
    assert_eq!(fx.cursor(G), Some(1));
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(2));
}

/// A seek's tracker carries the token the fold gave the group, whatever
/// term the fold names it by.
#[tokio::test]
async fn a_seek_takes_the_tables_token() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    fx.set(|s| s.fold_term = Some(7));
    fx.groups
        .seek(&key(G), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(1));
}

/// A poll whose new group's creation lost to another group's delete
/// hydrates again rather than answering lapsed.
#[tokio::test]
async fn a_poll_racing_another_delete_retries() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    fx.groups
        .seek(&key(OTHER), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("other");
    fx.set(|s| {
        s.inject.push(GroupEntry {
            group: OTHER.into(),
            op: GroupOp::Delete,
        })
    });
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(1));
}

/// Slots go with a delete, with a newer term, on step-down, and when idle
/// with no standing claim.
#[tokio::test]
async fn slots_are_evicted() {
    let fx = fixture(5);
    fx.durable(G).await;
    fx.durable(OTHER).await;
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    assert_eq!(fx.poll(OTHER, 1).await.expect("poll"), vec![0]);
    assert!(
        fx.groups
            .delete(&key(OTHER), later())
            .await
            .expect("delete")
    );
    assert_eq!(fx.groups.tracked(), 1, "a deleted group kept its slot");

    assert_eq!(fx.poll(OTHER, 1).await.expect("poll"), vec![0]);
    fx.fake().new_term();
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![1]);
    assert_eq!(fx.groups.tracked(), 1, "an old term's tracker was kept");

    fx.groups.step_down(&key(G), fx.fake().state.lock().term());
    assert_eq!(fx.groups.tracked(), 0, "a former leader kept its trackers");

    // Its claim on 0 from the last term still stands.
    assert_eq!(fx.poll(OTHER, 1).await.expect("poll"), vec![1]);
    let now = Instant::now();
    fx.groups
        .extend(&key(OTHER), 1, 1, Duration::from_secs(3600), now, later())
        .await
        .expect("extend");
    let idle = now + Duration::from_secs(11 * 60);
    assert_eq!(
        fx.groups.evict_idle(idle),
        0,
        "a standing claim was evicted"
    );
    fx.groups.ack(&key(OTHER), 1, later()).await.expect("ack");
    assert_eq!(fx.groups.evict_idle(idle + Duration::from_secs(1)), 1);
    assert_eq!(fx.groups.tracked(), 0);
}

/// Dead letter, extend and discard through the public API.
#[tokio::test]
async fn dead_letter_extend_and_discard() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    let now = Instant::now();
    fx.groups
        .extend(&key(G), 1, 1, VIS, now, later())
        .await
        .expect("extend");
    assert!(matches!(
        fx.groups.extend(&key(G), 1, 2, VIS, now, later()).await,
        Err(BrokerError::GroupClaimLapsed { offset: 1 })
    ));
    assert!(matches!(
        fx.groups.extend(&key(G), 5, 1, VIS, now, later()).await,
        Err(BrokerError::GroupOffsetNotHandedOut { offset: 5, .. })
    ));
    assert!(
        fx.groups
            .dead_letter(&key(G), 0, later())
            .await
            .expect("dead")
    );
    assert!(
        !fx.groups
            .dead_letter(&key(G), 0, later())
            .await
            .expect("again")
    );
    assert_eq!(fx.dead(G), vec![0]);
    assert_eq!(fx.cursor(G), Some(1));
    assert!(
        fx.groups
            .discard(&key(G), 0, later())
            .await
            .expect("discard")
    );
    assert!(fx.dead(G).is_empty());
    assert!(!fx.groups.discard(&key(G), 0, later()).await.expect("again"));
}

/// **A claim survives a change of leader** (#2644): the new leader hands
/// the record to nobody else, the holder can still extend and settle it,
/// and the attempt count carries over.
#[tokio::test]
async fn a_claim_survives_a_change_of_leader() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 3).await;
    let worker = GroupConsumer::new("svc", "w", 1, false);
    let now = Instant::now();
    assert_eq!(
        fx.poll_as(2, now, &worker).await.expect("poll"),
        [(0, 1), (1, 1)]
    );
    fx.fake().new_term();
    assert_eq!(
        fx.poll(G, 3).await.expect("poll"),
        vec![2],
        "a standing claim went to someone else"
    );
    fx.groups
        .extend(&key(G), 0, 1, VIS, Instant::now(), later())
        .await
        .expect("the holder extends its claim on the new leader");
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    // Once they lapse they are owed again, at their next attempt.
    let lapsed = Instant::now() + VIS * 3;
    let other = GroupConsumer::new("svc", "other", 1, false);
    assert_eq!(
        fx.poll_as(3, lapsed, &other).await.expect("poll"),
        [(0, 2), (2, 2)]
    );
}

/// A poll hands out only what is below the commit bound it was given, and
/// reissues nothing: a record above the bound goes out on a later poll, once
/// the bound covers it. A test must not mistake that later hand-out for a
/// second one (#3122).
#[tokio::test]
async fn a_record_above_the_commit_bound_waits_for_a_later_poll() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    let below = |committed| {
        let fx = &fx;
        async move {
            let claimed = fx
                .groups
                .poll_below(
                    &key(G),
                    &fx.log,
                    move || Ok(committed),
                    10,
                    Instant::now(),
                    None,
                    None,
                    DEFAULT_CLAIMS,
                    later(),
                )
                .await
                .expect("poll");
            claimed.iter().map(|c| c.offset).collect::<Vec<_>>()
        }
    };
    assert_eq!(below(1).await, [0], "only the committed record goes out");
    assert_eq!(below(2).await, [1], "the claimed record went out again");
    assert_eq!(below(2).await, [0u64; 0], "both claims stand");
}

/// An extension is written too, so a new leader holds the claim for as
/// long as the extension asked, not the visibility timeout.
#[tokio::test]
async fn an_extension_survives_a_change_of_leader() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 1).await;
    let worker = GroupConsumer::new("svc", "w", 1, false);
    let now = Instant::now();
    assert_eq!(fx.poll_as(1, now, &worker).await.expect("poll"), [(0, 1)]);
    fx.groups
        .extend(&key(G), 0, 1, VIS * 10, now, later())
        .await
        .expect("extend");
    fx.fake().new_term();
    let past_visibility = Instant::now() + VIS * 2;
    let other = GroupConsumer::new("svc", "other", 1, false);
    assert_eq!(
        fx.poll_as(1, past_visibility, &other).await.expect("poll"),
        [],
        "the new leader forgot the extension"
    );
}

/// A member that reconnects after a change of leader and reclaims takes its
/// claims back from the new leader, at no attempt (#2647).
#[tokio::test]
async fn a_reclaim_on_the_new_leader_takes_the_claims_back() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 3).await;
    let now = Instant::now();
    let before = GroupConsumer::new("svc", "w", 7, false);
    assert_eq!(
        fx.poll_as(2, now, &before).await.expect("poll"),
        [(0, 1), (1, 1)]
    );
    fx.fake().new_term();
    let other = GroupConsumer::new("svc", "other", 1, false);
    assert_eq!(
        fx.poll_as(3, Instant::now(), &other).await.expect("poll"),
        [(2, 1)]
    );
    // A connection id on the new broker says nothing about the old one's.
    let after = GroupConsumer::new("svc", "w", 1, true);
    assert_eq!(
        fx.poll_as(3, Instant::now(), &after).await.expect("poll"),
        [(0, 1), (1, 1)]
    );
}

/// A write whose entry was proposed and then lost its term, or whose wait
/// ran out, is unsettled: it may commit, so a retry could write it twice.
/// One refused before it was proposed is not.
#[tokio::test]
async fn only_a_write_refused_before_its_proposal_is_not_unsettled() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);

    fx.set(|s| s.new_term_before_propose = true);
    let refused = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        matches!(refused, Err(BrokerError::StateNotReadable(_))),
        "a write refused before its proposal answered {refused:?}"
    );

    assert_eq!(fx.poll(G, 3).await.expect("poll"), Vec::<u64>::new());
    fx.set(|s| s.new_term_after_propose = true);
    let lost = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        matches!(
            lost,
            Err(BrokerError::WriteUnsettled {
                timed_out: false,
                ..
            })
        ),
        "a write whose term ended after its proposal answered {lost:?}"
    );

    assert_eq!(fx.poll(G, 3).await.expect("poll"), Vec::<u64>::new());
    fx.set(|s| s.stalled = true);
    let waited = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        matches!(
            waited,
            Err(BrokerError::WriteUnsettled {
                timed_out: true,
                ..
            })
        ),
        "a write whose commit wait ran out answered {waited:?}"
    );
}

/// **An acknowledged ack is not handed out again after a change of leader**,
/// even when it was above a gap: here 1 is acked while 0 is still out. No
/// advance covers 1, so the ack is answered only once its own entry has
/// applied, and the next leader takes 1 as settled rather than restoring its
/// claim. `a_raft_hand_over_keeps_every_kind_of_acknowledged_write` caught
/// this as "offset 186 was handed out again after an acknowledged ack".
#[tokio::test]
async fn an_ack_above_a_gap_survives_a_change_of_leader() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    let worker = GroupConsumer::new("svc", "w", 1, false);
    assert_eq!(
        fx.poll_as(2, Instant::now(), &worker).await.expect("poll"),
        [(0, 1), (1, 1)]
    );
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    fx.fake().new_term();
    let lapsed = Instant::now() + VIS * 3;
    let other = GroupConsumer::new("svc", "other", 1, false);
    let handed = fx.poll_as(3, lapsed, &other).await.expect("poll");
    assert!(
        handed.iter().all(|(offset, _)| *offset != 1),
        "1 was handed out again after its ack was answered: {handed:?}"
    );
}

/// **A repeated ack of a record acked above a gap writes nothing**: the
/// table already holds it, so the retry is answered from there.
#[tokio::test]
async fn a_repeated_ack_above_a_gap_writes_one_entry() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    let k = key(G);
    fx.groups.ack(&k, 1, later()).await.expect("ack");
    let before = fx.fake().state.lock().next_index;
    fx.groups.ack(&k, 1, later()).await.expect("repeated ack");
    assert_eq!(entries_since(&fx, before), 0, "the repeat wrote an entry");
    let acked: Vec<u64> = fx
        .fake()
        .groups
        .read()
        .table()
        .group(G)
        .map(|s| s.acked.iter().copied().collect())
        .unwrap_or_default();
    assert_eq!(acked, vec![1]);
    // The gap still closes over it.
    fx.groups.ack(&k, 0, later()).await.expect("ack 0");
    let cursor = fx.fake().groups.read().table().group(G).map(|s| s.cursor);
    assert_eq!(cursor, Some(2));
}

/// **A redriven dead letter's ack survives a change of leader** when the
/// advance over the dead letter was lost: the rebuilt tracker settles the
/// dead letter above the table's cursor, so the record's ack is below the
/// tracker's position but not the table's, and only its own entry keeps it.
#[tokio::test]
async fn a_redriven_ack_above_the_tables_cursor_survives_a_change_of_leader() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    // 0's dead letter committed and the advance over it did not.
    let cre = fx.fake().groups.read().table().group(G).expect("group").cre;
    let index = {
        let mut state = fx.fake().state.lock();
        state.next_index += 1;
        state.next_index
    };
    let dead = GroupEntry {
        group: G.to_owned(),
        op: GroupOp::DeadLetter { cre, offset: 0 },
    };
    fx.fake().groups.write().apply(TERM, index, &dead);
    fx.fake().new_term();
    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );
    let worker = GroupConsumer::new("svc", "w", 1, false);
    let handed = fx.poll_as(1, Instant::now(), &worker).await.expect("poll");
    assert_eq!(handed.first().map(|(offset, _)| *offset), Some(0));
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(0));
    fx.fake().new_term();
    let lapsed = Instant::now() + VIS * 3;
    let other = GroupConsumer::new("svc", "other", 1, false);
    let handed = fx.poll_as(2, lapsed, &other).await.expect("poll");
    assert!(
        handed.iter().all(|(offset, _)| *offset != 0),
        "0 was handed out again after its ack was answered: {handed:?}"
    );
}

/// Two out-of-order acks on one group: the second proposes while the first
/// still waits for its commit, and both are in the table once answered.
#[tokio::test]
async fn out_of_order_acks_commit_together() {
    use std::sync::atomic::Ordering;
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    // A read index taken now covers neither ack, and nothing commits.
    fx.set(|state| state.lag_reads = true);
    fx.fake().closed.store(true, Ordering::SeqCst);
    let pending_acks = || {
        fx.fake()
            .state
            .lock()
            .pending
            .iter()
            .filter(|(_, entry)| matches!(entry.op, GroupOp::Ack { .. }))
            .count()
    };
    let both_proposed = async {
        let proposed = tokio::time::timeout(Duration::from_secs(2), async {
            while pending_acks() < 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok();
        fx.fake().closed.store(false, Ordering::SeqCst);
        fx.fake().opened.notify_waiters();
        proposed
    };
    let k = key(G);
    let (two, one, proposed) = tokio::join!(
        fx.groups.ack(&k, 2, later()),
        fx.groups.ack(&k, 1, later()),
        both_proposed,
    );
    assert!(
        proposed,
        "the second ack waited for the first's commit before proposing"
    );
    two.expect("ack 2");
    one.expect("ack 1");
    let acked: Vec<u64> = fx
        .fake()
        .groups
        .read()
        .table()
        .group(G)
        .map(|s| s.acked.iter().copied().collect())
        .unwrap_or_default();
    assert_eq!(acked, vec![1, 2]);
}

/// Acks that wait for the slot together are one proposal, not one each, and
/// the cursor still moves over exactly the records that were acked.
#[tokio::test]
async fn acks_waiting_for_the_slot_are_written_together() {
    let fx = fixture(5);
    publish(&fx.log, 4).await;
    assert_eq!(fx.poll(G, 4).await.expect("poll"), vec![0, 1, 2, 3]);
    let k = key(G);
    let cell = Arc::clone(&fx.groups.slots.lock().slots.get(&k).expect("slot").cell);
    let held = cell.lock_owned().await;
    let before = fx.fake().state.lock().next_index;
    let waiting = || {
        fx.groups
            .slots
            .lock()
            .slots
            .get(&k)
            .map_or(0, |slot| slot.acks.lock().len())
    };
    let release = async {
        while waiting() < 4 {
            tokio::task::yield_now().await;
        }
        drop(held);
    };
    let ((three, zero, two, one), ()) = tokio::join!(
        async {
            tokio::join!(
                fx.groups.ack(&k, 3, later()),
                fx.groups.ack(&k, 0, later()),
                fx.groups.ack(&k, 2, later()),
                fx.groups.ack(&k, 1, later()),
            )
        },
        release,
    );
    for answer in [three, zero, two, one] {
        answer.expect("ack");
    }
    let written = fx.fake().state.lock().next_index - before;
    assert_eq!(written, 1, "each ack wrote its own entry");
    assert_eq!(fx.cursor(G), Some(4));
}

/// The slot's cell, to hold it while acks queue.
fn slot_cell(fx: &Fixture, key: &GroupKey) -> Arc<Mutex<Option<Tracked>>> {
    Arc::clone(&fx.groups.slots.lock().slots.get(key).expect("slot").cell)
}

/// Acks queued on the group's slot.
fn queued(fx: &Fixture, key: &GroupKey) -> usize {
    fx.groups
        .slots
        .lock()
        .slots
        .get(key)
        .map_or(0, |slot| slot.acks.lock().len())
}

/// Hold the slot until `n` acks wait for it, then let go.
async fn release_when_queued(
    fx: &Fixture,
    key: &GroupKey,
    n: usize,
    held: OwnedMutexGuard<Option<Tracked>>,
) {
    while queued(fx, key) < n {
        tokio::task::yield_now().await;
    }
    drop(held);
}

fn entries_since(fx: &Fixture, before: u64) -> u64 {
    fx.fake().state.lock().next_index - before
}

/// A refused ack in a batch is its own answer: the others still write, as
/// one proposal.
#[tokio::test]
async fn a_refused_ack_does_not_take_the_batch_with_it() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    let k = key(G);
    let held = slot_cell(&fx, &k).lock_owned().await;
    let before = fx.fake().state.lock().next_index;
    let ((zero, never, one), ()) = tokio::join!(
        async {
            tokio::join!(
                fx.groups.ack(&k, 0, later()),
                // Never handed out.
                fx.groups.ack(&k, 2, later()),
                fx.groups.ack(&k, 1, later()),
            )
        },
        release_when_queued(&fx, &k, 3, held),
    );
    zero.expect("ack 0");
    one.expect("ack 1");
    never.expect_err("ack of a record nobody was given");
    assert_eq!(fx.cursor(G), Some(2));
    assert_eq!(
        entries_since(&fx, before),
        1,
        "the acks wrote an entry each"
    );
}

/// The ack that takes the slot is the refused one: it gets its error, and
/// the others are asked again and written together.
#[tokio::test]
async fn a_refused_caller_gets_its_error_and_the_rest_are_written() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    let k = key(G);
    let held = slot_cell(&fx, &k).lock_owned().await;
    let before = fx.fake().state.lock().next_index;
    let ((never, zero, one), ()) = tokio::join!(
        async {
            tokio::join!(
                // First in line, so it takes the slot. Never handed out.
                fx.groups.ack(&k, 2, later()),
                fx.groups.ack(&k, 0, later()),
                fx.groups.ack(&k, 1, later()),
            )
        },
        release_when_queued(&fx, &k, 3, held),
    );
    never.expect_err("ack of a record nobody was given");
    zero.expect("ack 0");
    one.expect("ack 1");
    assert_eq!(fx.cursor(G), Some(2));
    assert_eq!(
        entries_since(&fx, before),
        1,
        "the acks wrote an entry each"
    );
}

/// A stale ack of a redriven record in a batch is the only one refused
/// (#3653). The redriven record is still owed.
#[tokio::test]
async fn a_stale_redriven_ack_in_a_batch_is_the_only_one_refused() {
    let fx = fixture(1);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![1]);
    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );
    let k = key(G);
    let held = slot_cell(&fx, &k).lock_owned().await;
    let ((stale, fine), ()) = tokio::join!(
        async { tokio::join!(fx.groups.ack(&k, 0, later()), fx.groups.ack(&k, 1, later())) },
        release_when_queued(&fx, &k, 2, held),
    );
    assert!(matches!(
        stale,
        Err(BrokerError::GroupClaimLapsed { offset: 0 })
    ));
    fine.expect("ack 1");
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
}

/// A new leader cuts the batch's proposal: no ack in it is answered OK.
#[tokio::test]
async fn a_leader_change_mid_batch_answers_no_ack_ok() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    let k = key(G);
    let held = slot_cell(&fx, &k).lock_owned().await;
    fx.fake()
        .closed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let cut = async {
        release_when_queued(&fx, &k, 3, held).await;
        while fx.fake().state.lock().pending.is_empty() {
            tokio::task::yield_now().await;
        }
        fx.fake().new_term();
        open(fx.fake());
    };
    let ((zero, one, two), ()) = tokio::join!(
        async {
            tokio::join!(
                fx.groups.ack(&k, 0, later()),
                fx.groups.ack(&k, 1, later()),
                fx.groups.ack(&k, 2, later()),
            )
        },
        cut,
    );
    assert!(
        zero.is_err() && one.is_err() && two.is_err(),
        "a cut ack answered OK: {zero:?} {one:?} {two:?}"
    );
    assert_eq!(fx.cursor(G), Some(0));
}

/// A proposal that may still commit is unknown to every ack in it, not a
/// refusal.
#[tokio::test]
async fn a_batch_whose_write_may_commit_is_unknown_to_every_ack() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    let k = key(G);
    let held = slot_cell(&fx, &k).lock_owned().await;
    fx.set(|state| state.unsettle_next = true);
    let ((zero, one, two), ()) = tokio::join!(
        async {
            tokio::join!(
                fx.groups.ack(&k, 0, later()),
                fx.groups.ack(&k, 1, later()),
                fx.groups.ack(&k, 2, later()),
            )
        },
        release_when_queued(&fx, &k, 3, held),
    );
    for answer in [zero, one, two] {
        assert!(
            matches!(answer, Err(BrokerError::WriteUnsettled { .. })),
            "answered {answer:?}"
        );
    }
}

/// An ack whose future is dropped while it waits leaves the queue, so a
/// later ack does not write it.
#[tokio::test]
async fn a_dropped_ack_is_not_written_by_a_later_one() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    let k = key(G);
    let held = slot_cell(&fx, &k).lock_owned().await;
    let gone = tokio::time::timeout(Duration::from_millis(50), fx.groups.ack(&k, 0, later())).await;
    assert!(gone.is_err(), "the ack should still be waiting");
    assert_eq!(queued(&fx, &k), 0, "the dropped ack stayed queued");
    drop(held);
    fx.groups.ack(&k, 1, later()).await.expect("ack 1");
    let written = fx.fake().state.lock().proposals.last().cloned();
    assert_eq!(
        written.map(|ops| ops.len()),
        Some(1),
        "the later ack wrote the dropped one too"
    );
    assert_eq!(fx.cursor(G), Some(0));
}

/// An ack a holder of the slot took, whose holder then vanished, is not
/// answered with the refusal of the slot: it may have been written.
#[tokio::test]
async fn an_ack_taken_by_a_vanished_holder_is_unknown() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    let k = key(G);
    let held = slot_cell(&fx, &k).lock_owned().await;
    let vanish = async {
        while queued(&fx, &k) < 1 {
            tokio::task::yield_now().await;
        }
        // The holder took the queue and was dropped before it answered.
        let taken = std::mem::take(
            &mut *fx
                .groups
                .slots
                .lock()
                .slots
                .get(&k)
                .expect("slot")
                .acks
                .lock(),
        );
        drop(taken);
        fx.groups.fences.lock().insert(shard_id(&k), 1);
        drop(held);
    };
    let (answer, ()) = tokio::join!(fx.groups.ack(&k, 0, later()), vanish);
    assert!(
        matches!(answer, Err(BrokerError::WriteUnsettled { .. })),
        "answered {answer:?}"
    );
}

/// Acks waiting outside the slot are cut by a new leader: neither is
/// answered OK, and the table holds neither.
#[tokio::test]
async fn out_of_order_acks_cut_by_a_new_term_fail() {
    use std::sync::atomic::Ordering;
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.set(|state| state.lag_reads = true);
    fx.fake().closed.store(true, Ordering::SeqCst);
    let cut = async {
        let proposed = both_pending(fx.fake()).await;
        fx.fake().new_term();
        open(fx.fake());
        proposed
    };
    let k = key(G);
    let (two, one, proposed) = tokio::join!(
        fx.groups.ack(&k, 2, later()),
        fx.groups.ack(&k, 1, later()),
        cut,
    );
    assert!(proposed, "the second ack waited for the first's commit");
    assert!(two.is_err() && one.is_err(), "a cut ack answered OK");
    let acked = fx
        .fake()
        .groups
        .read()
        .table()
        .group(G)
        .map(|s| s.acked.len());
    assert_eq!(acked, Some(0), "the table holds a cut ack");
}

/// Bounded: true once two entries wait, false after two seconds.
async fn both_pending(fake: &Fake) -> bool {
    tokio::time::timeout(Duration::from_secs(2), async {
        while fake.state.lock().pending.len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok()
}

fn open(fake: &Fake) {
    fake.closed
        .store(false, std::sync::atomic::Ordering::SeqCst);
    fake.opened.notify_waiters();
}

/// An ack waiting outside the slot whose entry applies after the apply path
/// forgot its tracker is answered lapsed, not OK.
#[tokio::test]
async fn an_applied_ack_whose_tracker_was_forgotten_is_lapsed() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.set(|state| state.lag_reads = true);
    fx.fake()
        .closed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let forget = async {
        let proposed = both_pending(fx.fake()).await;
        fx.fake().groups.write().untrack(G);
        open(fx.fake());
        proposed
    };
    let k = key(G);
    let (two, one, proposed) = tokio::join!(
        fx.groups.ack(&k, 2, later()),
        fx.groups.ack(&k, 1, later()),
        forget,
    );
    assert!(proposed, "the second ack waited for the first's commit");
    for (offset, answer) in [(2, two), (1, one)] {
        assert!(
            matches!(answer, Err(BrokerError::GroupClaimLapsed { offset: o }) if o == offset),
            "ack {offset}: {answer:?}"
        );
    }
}

/// An ack whose entry applies after this member was deposed took effect,
/// so it is answered OK. A lapsed answer would promise a redelivery the
/// settled record never gets.
#[tokio::test]
async fn an_ack_that_applies_after_a_deposition_is_answered() {
    ack_that_applies_after_a_deposition(ClaimsSetting::Leader).await;
    ack_that_applies_after_a_deposition(ClaimsSetting::Durable).await;
}

async fn ack_that_applies_after_a_deposition(claims: ClaimsSetting) {
    let fx = fixture(5);
    if claims == ClaimsSetting::Durable {
        fx.durable(G).await;
    }
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    fx.set(|state| state.lag_reads = true);
    fx.fake()
        .closed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    // The entry is in the log when the term ends, so the successor commits
    // it; this member applies it as a follower.
    let depose = async {
        let proposed = tokio::time::timeout(Duration::from_secs(2), async {
            while fx.fake().state.lock().pending.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok();
        let term = fx.fake().state.lock().term();
        fx.set(|state| state.terms_passed += 1);
        fx.groups.step_down(&key(G), term);
        open(fx.fake());
        proposed
    };
    let k = key(G);
    let (acked, proposed) = tokio::join!(fx.groups.ack(&k, 0, later()), depose);
    assert!(proposed, "{claims:?}: the ack proposed nothing");
    acked.unwrap_or_else(|err| panic!("{claims:?}: an applied ack answered {err:?}"));
    assert_eq!(fx.cursor(G), Some(1), "{claims:?}");
    fx.set(|state| state.lag_reads = false);
    let next = fx.poll(G, 2).await.expect("the successor's poll");
    assert!(
        !next.contains(&0),
        "{claims:?}: an acknowledged ack was handed out again: {next:?}"
    );
}

fn read_rounds(fx: &Fixture) -> u64 {
    fx.fake().state.lock().read_rounds
}

/// An ack from a tracker current in the term this member still serves
/// takes no read-index round: its entries are bound to that term and
/// answered once applied.
#[tokio::test]
async fn an_ack_on_a_current_tracker_takes_no_read_index() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    let before = read_rounds(&fx);
    // As the broker settles: inherit, then ack.
    for offset in [0, 2, 1] {
        assert!(
            fx.groups
                .inherit_below(&key(G), 3, offset, later())
                .await
                .expect("inherit")
        );
        fx.groups.ack(&key(G), offset, later()).await.expect("ack");
    }
    assert_eq!(read_rounds(&fx), before, "a settle took a read index");
    assert_eq!(fx.cursor(G), Some(3));
}

/// After a change of leader the tracker is of an older term, so the ack
/// confirms the new term by a read index and hydrates before it decides.
#[tokio::test]
async fn an_ack_after_a_change_of_leader_takes_a_read_index() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.fake().new_term();
    let before = read_rounds(&fx);
    // The rebuilt tracker has handed nothing out until it inherits.
    let refused = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        matches!(refused, Err(BrokerError::GroupOffsetNotHandedOut { .. })),
        "{refused:?}"
    );
    assert_eq!(
        read_rounds(&fx),
        before + 1,
        "the ack skipped the read index"
    );
    assert!(
        fx.groups
            .inherit_below(&key(G), 3, 0, later())
            .await
            .expect("inherit")
    );
    let before = read_rounds(&fx);
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(
        read_rounds(&fx),
        before,
        "the new term's tracker is current"
    );
    assert_eq!(fx.cursor(G), Some(1));
    // The rebuilt tracker kept the other claims.
    assert_eq!(fx.poll(G, 3).await.expect("poll"), Vec::<u64>::new());
}

/// A settle that writes more than one entry proposes them as one write, in
/// order, and they apply in that order.
#[tokio::test]
async fn a_settle_proposes_its_entries_as_one_write() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    // 0's dead letter committed and the advance over it did not, so its
    // redriven ack writes a finish and an ack of its own.
    let cre = fx.fake().groups.read().table().group(G).expect("group").cre;
    let index = {
        let mut state = fx.fake().state.lock();
        state.next_index += 1;
        state.next_index
    };
    let dead = GroupEntry {
        group: G.to_owned(),
        op: GroupOp::DeadLetter { cre, offset: 0 },
    };
    fx.fake().groups.write().apply(TERM, index, &dead);
    fx.fake().new_term();
    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );
    let worker = GroupConsumer::new("svc", "w", 1, false);
    let handed = fx.poll_as(1, Instant::now(), &worker).await.expect("poll");
    assert_eq!(handed.first().map(|(offset, _)| *offset), Some(0));
    let cre = fx.fake().groups.read().table().group(G).expect("group").cre;
    let settle = vec![
        GroupOp::FinishRedrive { cre, offset: 0 },
        GroupOp::Ack { cre, offset: 0 },
    ];
    let proposals = fx.fake().state.lock().proposals.len();
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    let state = fx.fake().state.lock();
    assert_eq!(
        &state.proposals[proposals..],
        std::slice::from_ref(&settle),
        "the settle's entries were not one proposal"
    );
    let applied: Vec<GroupOp> = state
        .applied
        .iter()
        .rev()
        .take(2)
        .rev()
        .map(|(entry, folded)| {
            assert_eq!(*folded, Folded::Applied);
            entry.op.clone()
        })
        .collect();
    assert_eq!(applied, settle);
}

/// An ack that writes nothing answers from the applied cursor, which only a
/// read index makes safe: a deposed leader that still thinks it leads would
/// answer from a table its successor may have moved back.
#[tokio::test]
async fn an_ack_that_writes_nothing_takes_a_read_index() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    // A new term's tracker inherits 0, already below the cursor.
    fx.fake().new_term();
    assert!(
        !fx.groups
            .inherit_below(&key(G), 3, 0, later())
            .await
            .expect("inherit")
    );
    let before = read_rounds(&fx);
    fx.groups
        .ack(&key(G), 0, later())
        .await
        .expect("a no-op ack");
    assert_eq!(
        read_rounds(&fx),
        before + 1,
        "a no-op ack took no read index"
    );

    // Deposed without hearing of it: `leading` still names the old term.
    let deposed = fx.fake().state.lock().term();
    fx.set(|s| s.stale_leading = Some(deposed));
    fx.fake().new_term();
    let before = read_rounds(&fx);
    let answered = fx.groups.ack(&key(G), 0, later()).await;
    assert_eq!(read_rounds(&fx), before + 1);
    assert!(
        matches!(
            answered,
            Err(BrokerError::StateNotReadable(NotReadable::Refused))
        ),
        "a deposed leader answered a no-op ack: {answered:?}"
    );
}

/// A poll that skipped the read index and wrote no entry has nothing proving
/// the term, whatever records it returned.
#[test]
fn a_poll_without_an_entry_needs_a_read_index() {
    assert!(needs_read_index(Read::Skipped, false));
    assert!(!needs_read_index(Read::Skipped, true));
    assert!(!needs_read_index(Read::Index, false));
}

/// A deposed leader whose tracker still looks current skips the read index,
/// but the entries its ack writes are bound to the old term and refused, so
/// the ack fails and the table takes nothing.
#[tokio::test]
async fn a_deposed_leaders_writing_ack_fails() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    let deposed = fx.fake().state.lock().term();
    fx.set(|s| s.stale_leading = Some(deposed));
    fx.fake().new_term();
    let before = fx.fake().written().len();
    // 0 closes a run (an advance), 2 is above a gap (an ack of its own).
    for offset in [0, 2] {
        let answered = fx.groups.ack(&key(G), offset, later()).await;
        assert!(
            answered.is_err(),
            "a deposed leader's ack of {offset} answered {answered:?}"
        );
    }
    assert_eq!(
        fx.fake().written().len(),
        before,
        "an old term's write applied"
    );
    assert_eq!(fx.cursor(G), Some(0));
}

/// A successor seeks the group back over a record the deposed leader's
/// tracker holds settled. The deposed leader's ack of it writes nothing,
/// and must not answer OK from its own stale table.
#[tokio::test]
async fn a_deposed_leaders_ack_after_a_seek_back_fails() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(1));
    let deposed = fx.fake().state.lock().term();
    fx.set(|s| s.stale_leading = Some(deposed));
    fx.fake().new_term();
    // The successor's seek back to 0, committed but not yet applied here.
    fx.set(|s| {
        s.next_index += 1;
        let at = Proposed {
            term: s.term(),
            index: s.next_index,
            end: s.next_index + 1,
        };
        let seek = GroupEntry {
            group: G.to_owned(),
            op: GroupOp::Seek {
                to: 0,
                if_new: false,
            },
        };
        s.pending.push_back((at, seek));
    });
    let answered = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        answered.is_err(),
        "a deposed leader acked a record its successor owes again: {answered:?}"
    );
    assert_eq!(fx.cursor(G), Some(0), "the seek back applied");
}

impl Fixture {
    /// Poll at `now` as an unnamed consumer, returning `(offset, attempts)`.
    async fn poll_at(&self, max: usize, now: Instant) -> Result<Vec<(u64, u32)>> {
        let claimed = self
            .groups
            .poll_below(
                &key(G),
                &self.log,
                || Ok(u64::MAX),
                max,
                now,
                None,
                None,
                DEFAULT_CLAIMS,
                later(),
            )
            .await?;
        Ok(claimed.iter().map(|c| (c.offset, c.attempts)).collect())
    }

    fn proposals(&self) -> usize {
        self.fake().state.lock().proposals.len()
    }

    /// The token the table holds `G` under.
    fn tracker_cre(&self) -> CreationToken {
        self.fake()
            .groups
            .read()
            .table()
            .group(G)
            .expect("created")
            .cre
    }
}

/// A `leader` group's poll is a read: past the creation advance, a first
/// delivery and an extension propose nothing.
#[tokio::test]
async fn a_leader_held_poll_and_extension_write_nothing() {
    let fx = fixture(5);
    publish(&fx.log, 4).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    assert_eq!(
        fx.fake().written(),
        [GroupOp::Advance {
            cre: fx.tracker_cre(),
            to: 0
        }],
        "the first hand-out writes only the creation advance"
    );
    let before = fx.proposals();
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![2, 3]);
    let now = Instant::now();
    fx.groups
        .extend(&key(G), 2, 1, Duration::from_secs(60), now, later())
        .await
        .expect("extend");
    assert_eq!(
        fx.proposals(),
        before,
        "a leader-held poll or extension wrote"
    );
}

/// A leader-held claim is leader memory: the next leader hands the record
/// out again, as a first delivery, and an extension of the old claim is
/// answered lapsed.
#[tokio::test]
async fn a_leader_held_claim_is_redelivered_after_a_change_of_leader() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    fx.fake().new_term();
    let extended = fx
        .groups
        .extend(&key(G), 0, 1, VIS, Instant::now(), later())
        .await;
    assert!(
        matches!(extended, Err(BrokerError::GroupOffsetNotHandedOut { .. })),
        "{extended:?}"
    );
    assert_eq!(
        fx.poll_at(2, Instant::now()).await.expect("poll"),
        [(0, 1), (1, 1)]
    );
}

/// AttemptsKept: a redelivery writes its count before it is answered, and
/// the next leader counts on from it.
#[tokio::test]
async fn attempts_survive_a_change_of_leader() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    assert_eq!(fx.poll_at(1, Instant::now()).await.expect("poll"), [(0, 1)]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    assert_eq!(fx.poll_at(1, Instant::now()).await.expect("poll"), [(0, 2)]);
    assert!(
        fx.fake()
            .written()
            .iter()
            .any(|op| matches!(op, GroupOp::Attempts { records, .. } if records == &[(0, 2)])),
        "the redelivery's count was not written: {:?}",
        fx.fake().written()
    );
    fx.fake().new_term();
    assert_eq!(
        fx.poll_at(1, Instant::now()).await.expect("poll"),
        [(0, 3)],
        "the new leader lowered the count"
    );
}

/// DeliveriesBounded: a record whose latest delivery was a retry is
/// dead-lettered at its bound by the next leader, not handed out again.
#[tokio::test]
async fn a_retried_record_meets_its_bound_across_a_change_of_leader() {
    let fx = fixture(2);
    publish(&fx.log, 1).await;
    assert_eq!(fx.poll_at(1, Instant::now()).await.expect("poll"), [(0, 1)]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    assert_eq!(fx.poll_at(1, Instant::now()).await.expect("poll"), [(0, 2)]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    fx.fake().new_term();
    assert_eq!(
        fx.poll_at(1, Instant::now()).await.expect("poll"),
        [],
        "delivered a third time with a bound of two"
    );
    assert_eq!(fx.dead(G), vec![0]);
}

/// OneHolderPerTerm, KeepTrackerInTerm: a proposal refused while this
/// member still leads keeps the tracker, so its leader-held claims are not
/// handed out again in the same term. A refused poll gives back only what
/// it handed out, and the attempt with it.
#[tokio::test]
async fn a_refused_proposal_keeps_the_leader_held_claims() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    fx.set(|s| s.refuse_next = true);
    let acked = fx.groups.ack(&key(G), 1, later()).await;
    assert!(acked.is_err(), "a refused ack answered {acked:?}");
    assert_eq!(
        fx.poll(G, 3).await.expect("poll"),
        vec![2],
        "a standing claim was handed out twice in one term"
    );

    fx.groups.nack(&key(G), 2, later()).await.expect("nack");
    fx.set(|s| s.refuse_next = true);
    assert!(
        fx.poll(G, 3).await.is_err(),
        "the count's write was refused"
    );
    assert_eq!(
        fx.poll_at(3, Instant::now()).await.expect("poll"),
        [(2, 2)],
        "the refused poll kept its hand-out or its attempt"
    );
    // The refused ack settled nothing: 1 is still the consumer's to ack.
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    assert!(fx.fake().written().contains(&GroupOp::Ack {
        cre: fx.tracker_cre(),
        offset: 1
    }));
}

/// RollbackSettle, AckedStaysSettled: a refused ack is undone, so its
/// retry writes the finish of a redrive again, and the next leader does
/// not hand the record out.
#[tokio::test]
async fn a_refused_ack_is_undone_so_its_retry_writes_again() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    assert!(
        fx.groups
            .dead_letter(&key(G), 0, later())
            .await
            .expect("dead letter")
    );
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(2));
    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0]);

    fx.set(|s| s.refuse_next = true);
    assert!(fx.groups.ack(&key(G), 0, later()).await.is_err());
    fx.groups.ack(&key(G), 0, later()).await.expect("retry");
    assert!(
        fx.fake().written().contains(&GroupOp::FinishRedrive {
            cre: fx.tracker_cre(),
            offset: 0
        }),
        "the retry answered OK with the redrive still open"
    );
    fx.fake().new_term();
    assert_eq!(
        fx.poll(G, 2).await.expect("poll"),
        Vec::<u64>::new(),
        "an acknowledged record was handed out again"
    );
}

/// KeepTrackerInTerm: a refused seek or delete keeps the tracker and its
/// leader-held claims.
#[tokio::test]
async fn a_refused_seek_or_delete_keeps_the_leader_held_claims() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    fx.set(|s| s.refuse_next = true);
    assert!(
        fx.groups
            .seek(&key(G), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
            .await
            .is_err()
    );
    assert_eq!(
        fx.poll(G, 2).await.expect("poll"),
        Vec::<u64>::new(),
        "a refused seek dropped the claims"
    );
    fx.set(|s| s.refuse_next = true);
    assert!(fx.groups.delete(&key(G), later()).await.is_err());
    assert_eq!(
        fx.poll(G, 2).await.expect("poll"),
        Vec::<u64>::new(),
        "a refused delete dropped the claims"
    );
}

/// UntrackOnSeek: a seek answered unsettled keeps the tracker, and when it
/// applies the tracker goes, so the group is served from the seek's cursor
/// rather than the old incarnation's.
#[tokio::test]
async fn a_seek_answered_unsettled_retires_the_tracker_when_it_applies() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 3).await.expect("poll"), vec![0, 1, 2]);
    fx.set(|s| s.stalled = true);
    let sought = fx
        .groups
        .seek(&key(G), 0, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await;
    assert!(
        matches!(sought, Err(BrokerError::WriteUnsettled { .. })),
        "{sought:?}"
    );
    fx.set(|s| s.stalled = false);
    assert_eq!(
        fx.poll(G, 3).await.expect("poll"),
        vec![0, 1, 2],
        "the old incarnation's tracker served after the seek applied"
    );
}

/// Lease expiry against an ack: a late ack of a record whose claim lapsed
/// and went to another consumer still settles it, durably, and the next
/// leader hands out only what nobody acknowledged, counting on.
#[tokio::test]
async fn a_late_ack_after_a_lapse_stays_settled_across_a_change_of_leader() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    let t0 = Instant::now();
    assert_eq!(fx.poll_at(2, t0).await.expect("poll"), [(0, 1), (1, 1)]);
    let lapsed = t0 + VIS + Duration::from_secs(1);
    assert_eq!(fx.poll_at(2, lapsed).await.expect("poll"), [(0, 2), (1, 2)]);
    // The first consumer's ack of 1 arrives late, above the gap at 0.
    fx.groups.ack(&key(G), 1, later()).await.expect("late ack");
    fx.fake().new_term();
    assert_eq!(
        fx.poll_at(2, Instant::now()).await.expect("poll"),
        [(0, 3)],
        "an acknowledged record was handed out again"
    );
}

/// A retried ack is not answered before an entry of its own settles the
/// record: the first ack's advance is still in flight, and the table's
/// cursor, not the tracker's, says nothing durable covers it.
#[tokio::test]
async fn a_retried_ack_is_not_answered_before_it_is_durable() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    fx.set(|s| s.stalled = true);
    assert!(fx.groups.ack(&key(G), 0, later()).await.is_err());
    let retried = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        retried.is_err(),
        "the retry answered {retried:?} with nothing applied"
    );
    fx.fake().new_term();
    fx.set(|s| s.stalled = false);
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
}

/// A switch to `durable` writes the tracker's standing claims and the
/// counts it alone holds before its `Configure`, so the next leader keeps
/// both.
#[tokio::test]
async fn a_switch_to_durable_writes_the_leader_held_claims() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    let worker = GroupConsumer::new("svc", "w", 1, false);
    let now = Instant::now();
    assert_eq!(fx.poll_as(1, now, &worker).await.expect("poll"), [(0, 1)]);
    assert_eq!(fx.poll_at(1, now).await.expect("poll"), [(1, 1)]);
    fx.groups.nack(&key(G), 1, later()).await.expect("nack");
    fx.durable(G).await;
    let last = fx.fake().state.lock().proposals.last().cloned();
    fx.fake().new_term();
    let other = GroupConsumer::new("svc", "other", 2, false);
    let next = fx.poll_as(2, Instant::now(), &other).await.expect("poll");
    assert!(
        next.iter().all(|(offset, _)| *offset != 0),
        "the next leader handed a claim out twice: {next:?}"
    );
    assert_eq!(next, [(1, 2)], "the switch lost a count");
    assert!(
        matches!(
            last.as_deref(),
            Some([
                GroupOp::Claim { claims, .. },
                GroupOp::Attempts { records, .. },
                GroupOp::Configure { claims: ClaimsSetting::Durable },
            ]) if claims.records == [(0, 1)]
                && claims.holder.as_ref().is_some_and(|h| h.name == "w")
                && records == &[(1, 1)]
        ),
        "{last:?}"
    );
}

/// A poll and an extension sent while a switch to `durable` is proposed and
/// not yet applied wait for it, then write their claims. Neither hands out
/// or keeps a claim in leader memory in between, which the next leader
/// would not know about.
#[tokio::test]
async fn a_poll_and_an_extension_wait_for_a_switch_to_durable() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll_at(1, Instant::now()).await.expect("poll"), [(0, 1)]);
    // Nothing applies from the configure's proposal until the gate opens,
    // and a read index covers nothing pending.
    fx.set(|s| {
        s.lag_reads = true;
        s.close_after_propose = true;
    });
    let configure_pending = || {
        fx.fake()
            .state
            .lock()
            .pending
            .iter()
            .any(|(_, entry)| matches!(entry.op, GroupOp::Configure { .. }))
    };
    let polled = AtomicBool::new(false);
    let extended = AtomicBool::new(false);
    let k = key(G);
    let poll = async {
        let records = fx.poll(G, 1).await;
        polled.store(true, Ordering::SeqCst);
        records
    };
    let extend = async {
        let answer = fx
            .groups
            .extend(&k, 0, 1, VIS, Instant::now(), later())
            .await;
        extended.store(true, Ordering::SeqCst);
        answer
    };
    let gate = async {
        let proposed = tokio::time::timeout(Duration::from_secs(2), async {
            while !configure_pending() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok();
        // Give the poll and the extension every chance to answer early.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let early = (
            polled.load(Ordering::SeqCst),
            extended.load(Ordering::SeqCst),
        );
        let proposals = fx.proposals();
        fx.fake().closed.store(false, Ordering::SeqCst);
        fx.fake().opened.notify_waiters();
        (proposed, early, proposals)
    };
    let (set, records, extension, (proposed, early, at_open)) = tokio::join!(
        fx.groups
            .configure(&k, ClaimsSetting::Durable, later(), || Ok(())),
        poll,
        extend,
        gate,
    );
    assert!(proposed, "the configure was never proposed");
    assert_eq!(
        early,
        (false, false),
        "a poll or an extension answered before the switch applied"
    );
    assert!(
        matches!(
            fx.fake().state.lock().proposals[..at_open]
                .last()
                .map(Vec::as_slice),
            Some([.., GroupOp::Configure { .. }])
        ),
        "something was proposed after the configure, before it applied"
    );
    assert_eq!(set.expect("configure"), ClaimsSetting::Durable);
    assert_eq!(records.expect("poll"), vec![1]);
    extension.expect("extend");
    let after: Vec<Vec<GroupOp>> = fx.fake().state.lock().proposals[at_open..].to_vec();
    let claimed = |offset: u64| {
        after.iter().flatten().any(|op| {
            matches!(op, GroupOp::Claim { claims, .. }
                if claims.records.iter().any(|(o, _)| *o == offset))
        })
    };
    assert!(claimed(1), "the poll held its claim in memory: {after:?}");
    assert!(claimed(0), "the extension was not written: {after:?}");
}

/// An idle `leader` group's tracker that counts an unsettled delivery is
/// not evicted: that first delivery's count exists nowhere else.
#[tokio::test]
async fn an_idle_leader_held_tracker_keeps_its_counts() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let now = Instant::now();
    assert_eq!(fx.poll_at(1, now).await.expect("poll"), [(0, 1)]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    assert_eq!(fx.groups.evict_idle(now + Duration::from_secs(11 * 60)), 0);
    assert_eq!(fx.poll_at(1, Instant::now()).await.expect("poll"), [(0, 2)]);
}

/// A restored durable claim at its attempt bound is dead-lettered once it
/// lapses. The rebuilt tracker has not yet reached it with new hand-outs,
/// and must not take it for a new record after giving up on it.
#[tokio::test]
async fn a_restored_claim_at_its_bound_is_dead_lettered_when_it_lapses() {
    let fx = fixture(2);
    fx.durable(G).await;
    publish(&fx.log, 1).await;
    assert_eq!(fx.poll_at(1, Instant::now()).await.expect("poll"), [(0, 1)]);
    fx.groups.nack(&key(G), 0, later()).await.expect("nack");
    assert_eq!(fx.poll_at(1, Instant::now()).await.expect("poll"), [(0, 2)]);
    fx.fake().new_term();
    let lapsed = Instant::now() + VIS + Duration::from_secs(1);
    assert_eq!(
        fx.poll_at(1, lapsed).await.expect("poll"),
        [],
        "a record was handed out past its bound"
    );
    assert_eq!(fx.dead(G), vec![0]);
}

fn caught_up(fx: &Fixture) -> u64 {
    fx.fake().state.lock().caught_up
}

/// A poll on a tracker current in the term this member still serves takes
/// no read-index round: the claim entry it answers on is bound to that term
/// and answered once applied. It still waits for this member's own applies,
/// so it sees every publish acknowledged before it.
#[tokio::test]
async fn a_poll_on_a_current_tracker_takes_no_read_index() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 3).await;
    // The first poll hydrates, after a read index.
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    let (rounds, applies) = (read_rounds(&fx), caught_up(&fx));
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![1]);
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![2]);
    assert_eq!(read_rounds(&fx), rounds, "a poll took a read index");
    assert_eq!(caught_up(&fx), applies + 2, "a poll skipped its apply wait");
    assert!(
        fx.fake()
            .written()
            .iter()
            .filter(|op| matches!(op, GroupOp::Claim { .. }))
            .count()
            >= 3,
        "a hand-out went out without its claim entry"
    );
}

/// A leader-held claim writes no entry for a first delivery, so nothing
/// proves the term. Every poll takes the read index before it claims, and a
/// poll that did not claim anything before the round has nothing to lose.
#[tokio::test]
async fn a_leader_held_poll_takes_the_read_index() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    let rounds = read_rounds(&fx);
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![1]);
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![2]);
    assert_eq!(
        read_rounds(&fx),
        rounds + 2,
        "a leader-held poll skipped the read index"
    );
}

/// A leader-held group poll goes straight to `Await::All` rather than paying
/// for a wasted `Await::Own` pass that reads `leading`, takes the slot lock,
/// and bails out before calling `current_with` a second time (#3665).
#[tokio::test]
async fn a_leader_held_poll_skips_the_wasted_first_pass() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    // Hydrate the leader-held tracker first.
    assert_eq!(fx.poll(G, 1).await.expect("first poll"), vec![0]);
    assert_eq!(fx.groups.initial_poll_wait(&key(G)), Await::All);

    // Calling poll_once directly with initial_poll_wait claims on the very
    // first pass with Read::Index (never returning empty with Read::Skipped).
    let rounds = read_rounds(&fx);
    let (claimed, read, _wrote) = fx
        .groups
        .poll_once(
            &key(G),
            &fx.log,
            &|| Ok(u64::MAX),
            1,
            crate::queue::now(),
            None,
            None,
            ClaimsSetting::Leader,
            later(),
            fx.groups.initial_poll_wait(&key(G)),
        )
        .await
        .expect("single-pass leader-held poll");
    assert_eq!(
        claimed.iter().map(|c| c.offset).collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(read, Read::Index);
    assert_eq!(read_rounds(&fx), rounds + 1);

    // Switching to Durable switches initial_poll_wait back to Await::Own so
    // durable groups still skip the read index on a current tracker.
    fx.durable(G).await;
    assert_eq!(fx.groups.initial_poll_wait(&key(G)), Await::Own);
}

/// A deposed leader whose tracker looks current hands nothing out of a
/// leader-held group: the poll writes no entry, so the read index refuses it.
#[tokio::test]
async fn a_deposed_leaders_leader_held_poll_fails() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    let deposed = fx.fake().state.lock().term();
    fx.set(|s| {
        s.stale_leading = Some(deposed);
        s.refuse_reads = true;
    });
    fx.fake().new_term();
    let polled = fx.poll(G, 1).await;
    assert!(
        matches!(
            polled,
            Err(BrokerError::StateNotReadable(NotReadable::Refused))
        ),
        "a deposed leader handed out a record: {polled:?}"
    );
}

/// A poll that hands nothing out writes nothing, so no entry proves the
/// term. It answers empty only after a read index.
#[tokio::test]
async fn an_empty_poll_takes_a_read_index() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    let before = read_rounds(&fx);
    assert_eq!(fx.poll(G, 2).await.expect("poll"), Vec::<u64>::new());
    assert_eq!(
        read_rounds(&fx),
        before + 1,
        "an empty poll took no read index"
    );
}

/// A deposed leader whose tracker still looks current skips the read index,
/// but the claim entry its poll writes is bound to the old term and refused,
/// so the poll fails and hands nothing out.
#[tokio::test]
async fn a_deposed_leaders_poll_fails() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 3).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    let deposed = fx.fake().state.lock().term();
    fx.set(|s| s.stale_leading = Some(deposed));
    fx.fake().new_term();
    let before = fx.fake().written().len();
    let rounds = read_rounds(&fx);
    let polled = fx.poll(G, 1).await;
    assert_eq!(read_rounds(&fx), rounds, "the poll took a read index");
    assert!(
        matches!(
            polled,
            Err(BrokerError::StateNotReadable(NotReadable::Refused))
        ),
        "a deposed leader handed out a record: {polled:?}"
    );
    assert_eq!(
        fx.fake().written().len(),
        before,
        "an old term's claim applied"
    );
}

/// RefuseStaleRedrive (`FelixRaftGroupsStaleAckFinishesRedrive` fails
/// `RedriveDelivered` without it): an ack from the consumer that held a
/// record before it was dead-lettered is refused once the record is
/// redriven, writes nothing, and the record is delivered again.
#[tokio::test]
async fn a_stale_ack_of_a_redriven_record_is_refused() {
    stale_ack_of_a_redriven_record(ClaimsSetting::Leader).await;
    stale_ack_of_a_redriven_record(ClaimsSetting::Durable).await;
}

async fn stale_ack_of_a_redriven_record(claims: ClaimsSetting) {
    let fx = fixture(5);
    if claims == ClaimsSetting::Durable {
        fx.durable(G).await;
    }
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    assert!(
        fx.groups
            .dead_letter(&key(G), 0, later())
            .await
            .expect("dead letter")
    );
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );

    let before = fx.fake().state.lock().proposals.len();
    let stale = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        matches!(stale, Err(BrokerError::GroupClaimLapsed { offset: 0 })),
        "{claims:?}: {stale:?}"
    );
    assert_eq!(
        fx.fake().state.lock().proposals.len(),
        before,
        "{claims:?}: the stale ack wrote"
    );
    assert_eq!(
        fx.poll(G, 2).await.expect("poll"),
        vec![0],
        "{claims:?}: the redriven record was not delivered again"
    );
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
}

/// #3653, CountOwnDeliveries: a redriven record's poll gives up after its
/// claim is appended, and the claim commits anyway. The next leader restores
/// that claim, but nobody was told, so the stale ack from before the dead
/// letter is still refused. Once the claim lapses the record goes out again
/// and that ack is taken.
#[tokio::test]
async fn a_restored_claim_whose_poll_gave_up_is_not_a_delivery() {
    let fx = fixture(5);
    fx.durable(G).await;
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    assert!(
        fx.groups
            .dead_letter(&key(G), 0, later())
            .await
            .expect("dead letter")
    );
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );

    fx.set(|s| {
        s.stalled = true;
        s.lag_reads = true;
    });
    assert!(
        fx.poll(G, 2).await.is_err(),
        "the poll answered with its claim unapplied"
    );
    fx.set(|s| {
        s.stalled = false;
        s.lag_reads = false;
    });
    fx.fake().flush();
    fx.fake().new_term();

    let before = fx.fake().state.lock().proposals.len();
    let stale = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        matches!(stale, Err(BrokerError::GroupClaimLapsed { offset: 0 })),
        "{stale:?}"
    );
    assert_eq!(
        fx.fake().state.lock().proposals.len(),
        before,
        "the stale ack wrote"
    );

    let lapsed = Instant::now() + VIS * 3;
    let worker = GroupConsumer::new("svc", "w", 1, false);
    assert_eq!(
        fx.poll_as(2, lapsed, &worker).await.expect("poll"),
        [(0, 2)],
        "the redriven record was not delivered again"
    );
    fx.groups.ack(&key(G), 0, later()).await.expect("ack");
}

/// #3620, AckedStaysSettled: a retried ack of a redriven record below the
/// cursor proposes nothing, since the first ack already settled the
/// tracker. It is answered only once the first ack's finish has applied,
/// so a new leader never restores the redrive of a record acked OK.
#[tokio::test]
async fn a_retried_ack_of_a_redriven_record_waits_for_the_first_ack() {
    retried_ack_of_a_redriven_record(ClaimsSetting::Leader).await;
    retried_ack_of_a_redriven_record(ClaimsSetting::Durable).await;
}

async fn retried_ack_of_a_redriven_record(claims: ClaimsSetting) {
    let fx = fixture(5);
    if claims == ClaimsSetting::Durable {
        fx.durable(G).await;
    }
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    assert!(
        fx.groups
            .dead_letter(&key(G), 0, later())
            .await
            .expect("dead letter")
    );
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    assert_eq!(fx.cursor(G), Some(2));
    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0]);

    fx.set(|s| s.stalled = true);
    let first = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        matches!(first, Err(BrokerError::WriteUnsettled { .. })),
        "{first:?}"
    );
    let retried = fx.groups.ack(&key(G), 0, later()).await;
    assert!(
        retried.is_err(),
        "the retry answered {retried:?} before the finish applied"
    );
    fx.set(|s| s.stalled = false);
    fx.groups.ack(&key(G), 0, later()).await.expect("retry");
    fx.fake().new_term();
    let lapsed = Instant::now() + VIS * 3;
    assert_eq!(
        fx.poll_as(2, lapsed, &GroupConsumer::new("svc", "w", 1, false))
            .await
            .expect("poll"),
        [],
        "an acknowledged record was handed out again"
    );
}

/// A retried ack with nothing to write, answered once its term is over,
/// has seen no entry of that term apply. The first ack's entry may have
/// been cut, so the retry is not answered from the table. The term moving
/// on between the retry's read index and its wait is a preemption, so the
/// retry is driven step by step.
#[tokio::test]
async fn an_unwritten_ack_after_its_term_ended_is_not_answered_from_the_table() {
    let fx = fixture(5);
    let k = key(G);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    assert!(fx.groups.dead_letter(&k, 0, later()).await.expect("dead"));
    fx.groups.ack(&k, 1, later()).await.expect("ack");
    assert!(fx.groups.redrive(&k, 0, later()).await.expect("redrive"));
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0]);

    // The first ack proposes its finish, which does not commit.
    fx.set(|s| s.stalled = true);
    let first = fx.groups.ack(&k, 0, later()).await;
    assert!(
        matches!(first, Err(BrokerError::WriteUnsettled { .. })),
        "{first:?}"
    );
    // The retry takes a read index in the same term and finds nothing to
    // write: the first ack settled the tracker.
    let t1 = fx.fake().state.lock().term();
    fx.set(|s| s.stale_leading = Some(t1 + 100));
    let (fresh, mut guard, read) = fx
        .groups
        .current_with(&k, Await::Own, later())
        .await
        .expect("current");
    assert_eq!(read, Read::Index);
    assert_eq!(fresh.term, t1);
    let pending = fx
        .groups
        .propose_settled(&k, &mut guard, 0, Settled::Acked)
        .await
        .expect("settle");
    assert!(pending.is_none(), "the retry wrote");

    // Preempted here: the term ends, the successor cuts the finish, and this
    // member leads again and proposes in the new term.
    fx.fake().new_term();
    fx.groups.step_down(&k, t1);
    fx.set(|s| {
        s.stale_leading = None;
        s.stalled = false;
    });
    let t2 = fx.fake().state.lock().term();
    fx.groups.last_proposed.lock().insert(
        shard_id(&k),
        Proposed {
            term: t2,
            index: 1_000,
            end: 1_001,
        },
    );
    let answered = fx
        .groups
        .answer_unwritten(&k, &fresh, &guard, read, 0, later())
        .await;
    assert!(
        answered.is_err(),
        "a retry answered OK for a finish that never applied"
    );
    let redriven = fx
        .fake()
        .groups
        .read()
        .table()
        .group(G)
        .is_some_and(|state| state.redriven.contains(&0));
    assert!(redriven, "the cut finish applied");
}

/// A deposed leader's registry forgets its trackers, so nothing names one
/// of a term it no longer leads, and a snapshot install after that finds
/// none.
#[tokio::test]
async fn a_step_down_forgets_the_terms_trackers() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    assert!(fx.fake().groups.read().tracker(G).is_some());
    let term = fx.fake().state.lock().term();
    fx.fake().new_term();
    fx.groups.step_down(&key(G), term);
    assert_eq!(fx.fake().groups.read().tracker(G), None);
}

/// A step down forgets the shard's last proposed entry: a shard served
/// again from a fresh log must not wait on an entry of the old one.
#[tokio::test]
async fn a_step_down_forgets_the_last_proposed_entry() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    fx.durable(G).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    assert!(
        !fx.groups.last_proposed.lock().is_empty(),
        "a group entry was proposed"
    );
    let term = fx.fake().state.lock().term();
    fx.groups.step_down(&key(G), term);
    assert!(fx.groups.last_proposed.lock().is_empty());
}

/// #3620: a retried ack that writes nothing waits for the first ack's
/// entry, and when the fold drops that entry (a seek came between) it
/// answers the claim lapsed, never OK.
#[tokio::test]
async fn a_retried_ack_whose_first_entry_the_fold_dropped_is_lapsed() {
    retried_ack_whose_entry_was_dropped(ClaimsSetting::Leader).await;
    retried_ack_whose_entry_was_dropped(ClaimsSetting::Durable).await;
}

async fn retried_ack_whose_entry_was_dropped(claims: ClaimsSetting) {
    let fx = fixture(5);
    if claims == ClaimsSetting::Durable {
        fx.durable(G).await;
    }
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    assert!(
        fx.groups
            .dead_letter(&key(G), 0, later())
            .await
            .expect("dead letter")
    );
    fx.groups.ack(&key(G), 1, later()).await.expect("ack");
    assert!(
        fx.groups
            .redrive(&key(G), 0, later())
            .await
            .expect("redrive")
    );
    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0]);

    // Another proposer's seek lands just ahead of the first ack's finish,
    // which the fold will drop; neither applies yet, so the retry still holds
    // a current tracker. The seek keeps the cursor above 0, so the retry has
    // nothing of its own to write.
    fx.set(|s| {
        s.stalled = true;
        s.defer_inject = true;
        s.inject.push(GroupEntry {
            group: G.to_owned(),
            op: GroupOp::Seek {
                to: 2,
                if_new: false,
            },
        });
    });
    assert!(fx.groups.ack(&key(G), 0, later()).await.is_err());
    // The retry's read index sees none of it; its wait for the first ack's
    // entry applies the drop.
    fx.set(|s| {
        s.stalled = false;
        s.lag_reads = true;
    });
    let before = fx.fake().state.lock().proposals.len();
    let retried = fx.groups.ack(&key(G), 0, later()).await;
    assert_eq!(
        fx.fake().state.lock().proposals.len(),
        before,
        "the retry wrote"
    );
    assert!(
        matches!(retried, Err(BrokerError::GroupClaimLapsed { offset: 0 })),
        "{retried:?}"
    );
}

/// A group's claims setting is the table's: answered once its `Configure`
/// applied, kept across a seek and a delete, and reported by describe. A
/// group never configured reports the default.
#[tokio::test]
async fn a_claims_setting_survives_seek_and_delete() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    let describe = |group: &'static str| {
        let groups = &fx.groups;
        async move {
            groups
                .describe(&key(group), later())
                .await
                .expect("describe")
                .claims
        }
    };
    assert_eq!(describe(G).await, DEFAULT_CLAIMS);
    let set = fx
        .groups
        .configure(&key(G), ClaimsSetting::Durable, later(), || Ok(()))
        .await
        .expect("configure");
    assert_eq!(set, ClaimsSetting::Durable);
    assert_eq!(
        fx.fake().groups.read().table().setting(G),
        Some(ClaimsSetting::Durable),
        "answered before the configure applied"
    );
    assert_eq!(describe(G).await, ClaimsSetting::Durable);
    assert_eq!(describe(OTHER).await, DEFAULT_CLAIMS);

    // The same setting again writes nothing.
    let before = fx.fake().written().len();
    fx.groups
        .configure(&key(G), ClaimsSetting::Durable, later(), || Ok(()))
        .await
        .expect("configure again");
    assert_eq!(fx.fake().written().len(), before);

    assert_eq!(fx.poll(G, 2).await.expect("poll"), vec![0, 1]);
    fx.groups
        .seek(&key(G), 2, false, DEFAULT_CLAIMS, later(), || Ok(()))
        .await
        .expect("seek");
    assert_eq!(describe(G).await, ClaimsSetting::Durable);
    assert!(fx.groups.delete(&key(G), later()).await.expect("delete"));
    assert_eq!(describe(G).await, ClaimsSetting::Durable);

    fx.groups
        .configure(&key(G), ClaimsSetting::Leader, later(), || Ok(()))
        .await
        .expect("configure leader");
    assert_eq!(describe(G).await, ClaimsSetting::Leader);
}

/// A planned transfer writes the standing leader-held claims before it is
/// asked for, so the next leader holds them and hands the record to nobody
/// else while the claim stands.
#[tokio::test]
async fn a_planned_transfer_keeps_a_standing_claim() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    let worker = GroupConsumer::new("svc", "w", 1, false);
    assert_eq!(
        fx.poll_as(1, Instant::now(), &worker).await.expect("poll"),
        [(0, 1)]
    );
    let (fenced, flushed) = fx.groups.hand_over(&key(G), TERM, later()).await;
    flushed.expect("hand-over");
    fx.fake().new_term();
    drop(fenced);
    let other = GroupConsumer::new("svc", "other", 2, false);
    assert_eq!(
        fx.poll_as(2, Instant::now(), &other).await.expect("poll"),
        [(1, 1)],
        "the next leader handed out a claim that stands"
    );
}

/// HandOverAttempts (#3542): a record whose claim lapsed before the fence
/// is no longer held, but its count is written with the claims, so the
/// next leader delivers it as a second attempt.
#[tokio::test]
async fn a_lapsed_then_transferred_record_keeps_its_count() {
    let fx = fixture(5);
    publish(&fx.log, 1).await;
    let long_ago = Instant::now()
        .checked_sub(VIS * 2)
        .expect("a clock this old");
    assert_eq!(fx.poll_at(1, long_ago).await.expect("poll"), [(0, 1)]);
    let (fenced, flushed) = fx.groups.hand_over(&key(G), TERM, later()).await;
    flushed.expect("hand-over");
    fx.fake().new_term();
    drop(fenced);
    assert_eq!(
        fx.poll_at(1, Instant::now()).await.expect("poll"),
        [(0, 2)],
        "the transfer forgot a delivery"
    );
}

/// DrainBeforeFlush: a poll that took its slot before the fence is still
/// handing out when the hand-over starts. The flush waits for it, so the
/// claim it answers is written, and the next leader does not hand that
/// record to someone else.
#[tokio::test]
async fn a_poll_racing_the_fence_is_in_the_flush() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    // The poll's creation advance does not apply until the gate opens, so
    // the poll holds its slot with the claim handed out.
    fx.set(|s| s.close_after_propose = true);
    let advance_pending = || {
        fx.fake()
            .state
            .lock()
            .pending
            .iter()
            .any(|(_, entry)| matches!(entry.op, GroupOp::Advance { .. }))
    };
    let pending = || async {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !advance_pending() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the poll's creation advance was never proposed");
    };
    let worker = GroupConsumer::new("svc", "w", 1, false);
    let handed = AtomicBool::new(false);
    let hand_over = async {
        pending().await;
        let handing = fx.groups.hand_over(&key(G), TERM, later()).await;
        handed.store(true, Ordering::SeqCst);
        handing
    };
    let gate = async {
        pending().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let early = handed.load(Ordering::SeqCst);
        fx.fake().closed.store(false, Ordering::SeqCst);
        fx.fake().opened.notify_waiters();
        early
    };
    let (polled, (fenced, flushed), early) =
        tokio::join!(fx.poll_as(1, Instant::now(), &worker), hand_over, gate);
    assert!(!early, "the hand-over finished before the poll in flight");
    assert_eq!(polled.expect("poll"), [(0, 1)]);
    flushed.expect("hand-over");
    fx.fake().new_term();
    drop(fenced);
    let other = GroupConsumer::new("svc", "other", 2, false);
    assert_eq!(
        fx.poll_as(2, Instant::now(), &other).await.expect("poll"),
        [(1, 1)],
        "the flush missed a claim a poll in flight answered"
    );
}

/// While the fence is up every operation is refused as a moved shard. A
/// hand-over that fails, here a refused flush, lifts the fence once its
/// guard is dropped, and the leader serves the shard's groups again.
#[tokio::test]
async fn a_failed_hand_over_unfences() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    fx.set(|s| s.refuse_next = true);
    let (fenced, flushed) = fx.groups.hand_over(&key(G), TERM, later()).await;
    assert!(flushed.is_err(), "a refused flush answered {flushed:?}");
    let refused = fx.poll(G, 1).await;
    assert!(
        matches!(
            refused,
            Err(BrokerError::StateNotReadable(NotReadable::Refused))
        ),
        "a fenced poll answered {refused:?}"
    );
    drop(fenced);
    assert_eq!(fx.poll(G, 1).await.expect("the fence stayed up"), vec![1]);
}

/// A poll still waiting on its read index when a hand-over fences the shard
/// has handed nothing out, so it is refused and gives its slot to the drain.
/// The flush then skips no group, though the read index never answers.
#[tokio::test]
async fn a_poll_waiting_on_its_read_index_gives_way_to_the_fence() {
    use std::sync::atomic::Ordering;
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    fx.fake().reads_held.store(true, Ordering::SeqCst);
    let rounds = fx.fake().state.lock().read_rounds;
    let reading = || fx.fake().state.lock().read_rounds > rounds;
    let hand_over = async {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !reading() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the poll never took a read index");
        let bound = Instant::now() + Duration::from_millis(200);
        let handed = fx.groups.hand_over(&key(G), TERM, bound).await;
        fx.fake().reads_held.store(false, Ordering::SeqCst);
        fx.fake().opened.notify_waiters();
        handed
    };
    let (polled, (fenced, flushed)) = tokio::join!(fx.poll(G, 1), hand_over);
    assert!(
        matches!(
            polled,
            Err(BrokerError::StateNotReadable(NotReadable::Refused))
        ),
        "a poll waiting on its read index answered {polled:?}"
    );
    flushed.expect("the flush skipped the group the poll held");
    assert!(
        fx.fake()
            .written()
            .iter()
            .any(|op| matches!(op, GroupOp::Claim { .. })),
        "the first poll's claim was not handed over: {:?}",
        fx.fake().written()
    );
    drop(fenced);
}

/// A group whose slot stays busy past the drain's share of the bound is
/// skipped, and every other group's claims are still written.
#[tokio::test]
async fn a_busy_group_does_not_cost_another_groups_claims() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    assert_eq!(fx.poll(G, 1).await.expect("poll"), vec![0]);
    assert_eq!(fx.poll(OTHER, 1).await.expect("poll"), vec![0]);
    let stuck = {
        let slots = fx.groups.slots.lock();
        Arc::clone(&slots.slots.get(&key(G)).expect("a slot").cell)
    };
    let held = stuck.lock_owned().await;
    let bound = Instant::now() + Duration::from_millis(200);
    let (fenced, flushed) = fx.groups.hand_over(&key(G), TERM, bound).await;
    assert!(flushed.is_err(), "a skipped group went unreported");
    drop(held);
    fx.fake().new_term();
    drop(fenced);
    assert_eq!(
        fx.poll(OTHER, 2).await.expect("poll"),
        vec![1],
        "a busy group cost another group's claim"
    );
}

/// A group created for a client that asks for `durable` claims holds them
/// from its first hand-out: the `Configure` goes in the proposal that
/// creates the group, ahead of the creation, and the poll writes its claim.
#[tokio::test]
async fn a_group_created_durable_holds_its_first_claims_durably() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    let polled = fx
        .poll_creating(G, 1, ClaimsSetting::Durable)
        .await
        .expect("poll");
    assert_eq!(polled, vec![0]);
    let proposals = fx.fake().state.lock().proposals.clone();
    assert!(
        matches!(
            proposals.first().map(Vec::as_slice),
            Some([
                GroupOp::Configure {
                    claims: ClaimsSetting::Durable
                },
                GroupOp::Advance { .. }
            ])
        ),
        "not created durable: {proposals:?}"
    );
    assert!(
        matches!(
            proposals.last().map(Vec::as_slice),
            Some([GroupOp::Claim { .. }])
        ),
        "the first hand-out was not written: {proposals:?}"
    );
    assert_eq!(
        fx.fake().groups.read().table().setting(G),
        Some(ClaimsSetting::Durable)
    );
}

/// A group that exists keeps its setting whoever polls or seeks it: a
/// client that would create `durable` groups writes no `Configure` and no
/// claim on a `leader` group.
#[tokio::test]
async fn an_existing_group_keeps_its_setting_for_any_client() {
    let fx = fixture(5);
    publish(&fx.log, 3).await;
    let polled = fx
        .poll_creating(G, 1, ClaimsSetting::Leader)
        .await
        .expect("poll");
    assert_eq!(polled, vec![0]);
    let before = fx.proposals();
    let polled = fx
        .poll_creating(G, 1, ClaimsSetting::Durable)
        .await
        .expect("poll");
    assert_eq!(polled, vec![1]);
    fx.groups
        .seek(
            &key(G),
            0,
            false,
            ClaimsSetting::Durable,
            later(),
            || Ok(()),
        )
        .await
        .expect("seek");
    let after = fx.fake().state.lock().proposals[before..].to_vec();
    assert!(
        after
            .iter()
            .flatten()
            .all(|op| !matches!(op, GroupOp::Configure { .. } | GroupOp::Claim { .. })),
        "a client without leader claims changed a leader group: {after:?}"
    );
    assert_eq!(fx.fake().groups.read().table().setting(G), None);
}

/// A seek that creates a group for a client that asks for `durable` claims
/// writes the setting in the same proposal, ahead of the seek.
#[tokio::test]
async fn a_seek_that_creates_a_group_records_its_setting() {
    let fx = fixture(5);
    publish(&fx.log, 2).await;
    fx.groups
        .seek(
            &key(G),
            1,
            false,
            ClaimsSetting::Durable,
            later(),
            || Ok(()),
        )
        .await
        .expect("seek");
    let proposals = fx.fake().state.lock().proposals.clone();
    assert!(
        matches!(
            proposals.last().map(Vec::as_slice),
            Some([
                GroupOp::Configure {
                    claims: ClaimsSetting::Durable
                },
                GroupOp::Seek { .. }
            ])
        ),
        "not created durable: {proposals:?}"
    );
    assert_eq!(
        fx.fake().groups.read().table().setting(G),
        Some(ClaimsSetting::Durable)
    );
}

/// A slot an ack made is stamped from the runtime's clock, as every other
/// slot is. Read from the system clock it is already idle when a simulation's
/// virtual time runs ahead of it.
#[tokio::test(start_paused = true)]
async fn a_slot_made_by_an_ack_is_stamped_from_the_runtime_clock() {
    let fx = fixture(5);
    tokio::time::advance(Duration::from_secs(3600)).await;
    drop(fx.groups.ack_queue(&key(G)));
    assert_eq!(fx.groups.tracked(), 1);
    let evicted = fx
        .groups
        .evict_idle(super::super::now() + Duration::from_secs(60));
    assert_eq!(evicted, 0, "a new slot was idle at birth");
}

mod claims;
