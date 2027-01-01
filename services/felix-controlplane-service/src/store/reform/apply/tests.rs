//! Applying plans against emulated brokers.
use std::collections::BTreeSet;
use std::time::Instant;

use super::super::tests::{LOG, answer, copy, shard};
use super::super::{ReformPlans, ReformRestore, ReformScope, RestoreShard, SurveyKind};
use super::*;
use felix_storage::raft_copy::{DEFAULT_OFFSET_GAP, MIN_OFFSET_GAP, RESTORE_OFFSETS_PER_MILLI};

const NODES: [&str; 3] = ["a", "b", "c"];

/// Answer every survey of `kind` each node is asked, with `read`'s copy.
fn answer_all(
    plans: &ReformPlans,
    now: Instant,
    kind: SurveyKind,
    read: impl Fn(&str, &BTreeSet<u64>) -> felix_storage::raft_copy::WireCopy,
) -> usize {
    let mut asked = 0;
    for _ in 0..8 {
        let mut any = false;
        for node in NODES {
            for survey in plans.surveys_for(node, now) {
                assert_eq!(survey.kind, kind, "{survey:?}");
                any = true;
                asked += 1;
                let answer = answer(&survey, read(node, &survey.probes));
                assert_eq!(plans.record(node, vec![answer], now), (1, 0));
            }
        }
        if !any {
            break;
        }
    }
    asked
}

/// A plan surveyed to `done` with every broker answering `read`.
fn planned(
    now: Instant,
    read: impl Fn(&str, &BTreeSet<u64>) -> felix_storage::raft_copy::WireCopy,
) -> (ReformPlans, String) {
    let plans = ReformPlans::default();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    answer_all(&plans, now, SurveyKind::Survey, read);
    assert_eq!(plans.view(&id, now).unwrap().state, "done");
    (plans, id)
}

fn apply_state(plans: &ReformPlans, id: &str, now: Instant) -> ReformApplyView {
    let view = plans.view(id, now).unwrap();
    view.shards[0].apply.clone().expect("applied")
}

/// The whole log, committed, as a broker of this build reports it: with
/// the offset after its last entry, which a restore holds to its point.
fn whole(_: &str, probes: &BTreeSet<u64>) -> felix_storage::raft_copy::WireCopy {
    let mut read = copy(&LOG, Some(4), Some(2), probes);
    read.next_offset = Some(LOG.len() as u64);
    read
}

#[test]
fn a_plan_is_written_only_after_every_broker_stopped() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    assert_eq!(plans.apply(&id, &[], now), Ok(1));
    assert_eq!(apply_state(&plans, &id, now).state, "stopping");
    assert!(
        plans.take_due().is_empty(),
        "nothing is due before the stops"
    );

    assert_eq!(answer_all(&plans, now, SurveyKind::Stop, whole), 3);
    let mut due = plans.take_due();
    assert_eq!(due.len(), 1, "the compare passed");
    let due = due.remove(0);
    let (key, start) = (&due.key, &due.start);
    assert_eq!(key, &shard().key);
    assert_eq!((start.incarnation, start.expected_epoch), (3, 0));
    assert_eq!(start.base.base_last.map(|l| l.index), Some(4));
    assert_eq!(start.voters.len(), 3);
    assert_eq!(apply_state(&plans, &id, now).state, "writing");
    assert!(plans.take_due().is_empty(), "a write is taken once");

    due.answer(Ok(1));
    let view = apply_state(&plans, &id, now);
    assert_eq!((view.state.as_str(), view.epoch), ("starting", Some(1)));
    assert_eq!(answer_all(&plans, now, SurveyKind::Start, whole), 3);
    assert_eq!(apply_state(&plans, &id, now).state, "started");
    assert_eq!(plans.view(&id, now).unwrap().state, "applied");
}

/// A broker that predates stop rounds answers a stop as a read-only survey.
/// Its copy did not stop, so nothing is written.
#[test]
fn a_stop_answered_as_a_survey_is_ignored_and_the_round_fails() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    plans.apply(&id, &[], now).unwrap();
    for node in NODES {
        for survey in plans.surveys_for(node, now) {
            let mut old = answer(&survey, whole(node, &survey.probes));
            if node == "c" {
                old.kind = SurveyKind::Survey;
                assert_eq!(plans.record(node, vec![old], now), (0, 1));
            } else {
                assert_eq!(plans.record(node, vec![old], now), (1, 0));
            }
        }
    }
    assert!(plans.take_due().is_empty());
    let view = apply_state(&plans, &id, now);
    assert_eq!(
        (view.state.as_str(), view.waiting_on),
        ("stopping", vec!["c".to_string()])
    );

    let later = now + ROUND_TIMEOUT;
    let view = apply_state(&plans, &id, later);
    assert_eq!(view.state, "failed", "{view:?}");
    assert!(plans.take_due().is_empty());
    // Applying again asks for the stops again.
    assert_eq!(plans.apply(&id, &[], later), Ok(1));
}

/// A copy that took more entries between the plan and its stop makes a
/// different plan, which is never written.
#[test]
fn a_plan_that_changed_by_the_stop_is_skipped() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    plans.apply(&id, &[], now).unwrap();
    answer_all(&plans, now, SurveyKind::Stop, |node, probes| match node {
        "a" => copy(&[1, 1, 2, 2, 2, 2], Some(5), Some(2), probes),
        _ => whole(node, probes),
    });
    assert!(plans.take_due().is_empty());
    let view = apply_state(&plans, &id, now);
    assert_eq!(view.state, "changed", "{view:?}");
}

#[test]
fn a_plan_that_may_lose_records_needs_the_shard_named() {
    let now = Instant::now();
    let lossy = |node: &str, probes: &BTreeSet<u64>| match node {
        "a" => copy(&LOG, Some(1), Some(2), probes),
        _ => copy(&[], None, None, probes),
    };
    let (plans, id) = planned(now, lossy);
    assert_eq!(plans.apply(&id, &[], now), Ok(0));
    assert_eq!(apply_state(&plans, &id, now).state, "skipped");
    assert!(plans.surveys_for("a", now).is_empty(), "nothing is stopped");

    let named = [shard().key];
    assert_eq!(plans.apply(&id, &named, now), Ok(1));
    answer_all(&plans, now, SurveyKind::Stop, lossy);
    assert_eq!(plans.take_due().len(), 1);
}

#[test]
fn a_plan_still_surveying_or_unknown_is_not_applied() {
    let now = Instant::now();
    let plans = ReformPlans::default();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    assert!(plans.apply(&id, &[], now).is_err());
    assert!(plans.apply("nope", &[], now).is_err());
}

#[test]
fn a_refused_write_ends_the_shard() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    plans.apply(&id, &[], now).unwrap();
    answer_all(&plans, now, SurveyKind::Stop, whole);
    let due = plans.take_due().remove(0);
    due.answer(Err("the group is at epoch 1, not 0".to_string()));
    let view = apply_state(&plans, &id, now);
    assert_eq!(view.state, "failed");
    assert!(plans.surveys_for("a", now).is_empty(), "no start is asked");
}

/// A request dropped while its epoch write is in flight hands the write
/// back, so the next request writes it (or finds it written) instead of the
/// shard staying at `writing`.
#[test]
fn a_write_whose_request_was_dropped_is_taken_again() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    plans.apply(&id, &[], now).unwrap();
    answer_all(&plans, now, SurveyKind::Stop, whole);
    let first = plans.take_due();
    assert_eq!(first.len(), 1);
    assert!(plans.take_due().is_empty(), "taken once while in flight");
    drop(first);
    assert_eq!(apply_state(&plans, &id, now).state, "writing");

    let again = plans.take_due();
    assert_eq!(again.len(), 1, "the dropped write is due again");
    again.into_iter().for_each(|due| due.answer(Ok(1)));
    assert_eq!(apply_state(&plans, &id, now).state, "starting");
    assert!(
        plans.take_due().is_empty(),
        "an answered write is not redone"
    );
}

/// A broker cannot plan alone, so its `start` survey carries its part of
/// the plan; the other kinds leave the field out, as an older broker reads them.
/// The epoch write carries the same parts, so a broker that never got its
/// survey (the metadata leader changed) finds its start in the record.
#[test]
fn a_start_survey_carries_each_brokers_part_of_the_plan() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    plans.apply(&id, &[], now).unwrap();
    for survey in NODES.iter().flat_map(|node| plans.surveys_for(node, now)) {
        assert_eq!(survey.start, None);
        let json = serde_json::to_value(&survey).unwrap();
        assert!(json.get("start").is_none(), "{json}");
    }
    answer_all(&plans, now, SurveyKind::Stop, whole);
    let due = plans.take_due().remove(0);
    let written = due.start.starts.clone();
    due.answer(Ok(1));
    let mut asked = 0;
    for node in NODES {
        let survey = plans.surveys_for(node, now).remove(0);
        assert_eq!(survey.kind, SurveyKind::Start);
        let start = survey.start.expect("a start carries the plan");
        assert_eq!(
            written.get(node),
            Some(&start),
            "{node}: not in the epoch write"
        );
        assert!(start.voter.is_some(), "every copy holds the base");
        assert!(!start.needs_accept_loss);
        asked += 1;
    }
    assert_eq!(asked, 3);
}

fn restore(end: u64, incarnation: u64, offset_gap: Option<u64>) -> ReformRestore {
    ReformRestore {
        point: "nightly".to_string(),
        // Shown only: the first index never reads the point's time.
        taken_at_millis: felix_common::clock::wall_millis() - 60_000,
        shards: vec![RestoreShard {
            key: shard().key,
            incarnation,
            end,
        }],
        offset_gap,
        accept_short_gap: false,
    }
}

fn restore_plan(now: Instant, restore: ReformRestore) -> (ReformPlans, String) {
    let plans = ReformPlans::default();
    let id = plans.create(
        ReformScope::Cluster,
        Some(restore),
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    answer_all(&plans, now, SurveyKind::Survey, whole);
    (plans, id)
}

/// The epoch a restore writes starts on the time line at the control
/// plane's plan time plus the gap, so all of it is in the store before any
/// copy opens the epoch, and the post-stop re-plan reaches the index the
/// operator read. The point's own time is shown, never used.
#[test]
fn a_restore_writes_its_epoch_past_the_time_line_plus_the_gap() {
    let now = Instant::now();
    for (gap, written) in [(None, DEFAULT_OFFSET_GAP), (Some(1 << 33), 1 << 33)] {
        let before = felix_common::clock::wall_millis();
        let (plans, id) = restore_plan(now, restore(5, 3, gap));
        let view = plans.view(&id, now).unwrap();
        let stamped = view.restore.clone().expect("a restore");
        assert_eq!(stamped.offset_gap, written);
        assert!(stamped.planned_at_millis >= before);
        let first = RESTORE_OFFSETS_PER_MILLI * stamped.planned_at_millis + written;
        let plan = view.shards[0].plan.clone().expect("planned");
        assert_eq!(plan.first_index, first);
        assert_eq!(plan.offset_gap, Some(written));

        assert_eq!(plans.apply(&id, &[], now), Ok(1));
        answer_all(&plans, now, SurveyKind::Stop, whole);
        let due = plans.take_due();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].start.base.first_index, first);
        assert_eq!(due[0].start.base.base_last.map(|l| l.index), Some(4));
    }
}

/// Fable's fourth case: two plans from one backup, the newer applied
/// first. The older one's first index is lower on the time line, below
/// offsets the newer epoch gives out, so it is not applied after it.
#[test]
fn an_older_plan_is_not_applied_after_a_newer_one_wrote() {
    let now = Instant::now();
    let (plans, older) = restore_plan(now, restore(5, 3, None));
    let newer = plans.create(
        ReformScope::Cluster,
        Some(restore(5, 3, None)),
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    answer_all(&plans, now, SurveyKind::Survey, whole);
    {
        let mut all = plans.plans.lock();
        let plan = all.iter_mut().find(|p| p.id == newer).unwrap();
        plan.planned_at_millis += 1;
    }
    assert_eq!(plans.apply(&newer, &[], now), Ok(1));
    answer_all(&plans, now, SurveyKind::Stop, whole);
    plans
        .take_due()
        .into_iter()
        .for_each(|due| due.answer(Ok(1)));
    assert_eq!(apply_state(&plans, &newer, now).state, "starting");

    assert_eq!(plans.apply(&older, &[], now), Ok(0));
    assert_eq!(apply_state(&plans, &older, now).state, "stale");
    assert!(plans.take_due().is_empty());
}

/// After a backward clock step, a plan made on the epoch the newer write
/// created is not stale; one made on the older epoch still is.
#[test]
fn a_backward_clock_step_does_not_block_a_plan_on_the_newer_epoch() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    let at = {
        let mut all = plans.plans.lock();
        // The plan surveyed the epoch the earlier write created.
        all[0].shards[0].epoch = 1;
        all[0].planned_at_millis
    };
    plans
        .written
        .lock()
        .insert(shard().key, (at + 60_000, "earlier".to_string(), 1));
    assert_eq!(plans.apply(&id, &[], now), Ok(1));

    let (plans, id) = planned(now, whole);
    plans
        .written
        .lock()
        .insert(shard().key, (at + 60_000, "later".to_string(), 1));
    assert_eq!(plans.apply(&id, &[], now), Ok(0));
    let state = apply_state(&plans, &id, now);
    assert_eq!(state.state, "stale");
    assert!(state.reason.unwrap().contains("later"));
}

/// Two plans stamped in one millisecond: exactly one of them wins, by id.
#[test]
fn plans_in_one_millisecond_are_ordered_by_id() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    let at = plans.plans.lock()[0].planned_at_millis;
    let key = shard().key;
    plans
        .written
        .lock()
        .insert(key.clone(), (at, "0".to_string(), 1));
    assert_eq!(plans.apply(&id, &[], now), Ok(1));
    let (plans, id) = planned(now, whole);
    let at = plans.plans.lock()[0].planned_at_millis;
    plans.written.lock().insert(key, (at, "z".repeat(40), 1));
    assert_eq!(plans.apply(&id, &[], now), Ok(0));
}

/// A control-plane clock so far behind that the time line plus gap is below
/// the point's end would drop the gap; it is refused unless accepted.
#[test]
fn a_time_line_below_the_point_end_is_refused_unless_accepted() {
    let end = RESTORE_OFFSETS_PER_MILLI * felix_common::clock::wall_millis() + (1 << 41);
    let mut request = restore(end, 3, None);
    let planned = |request: ReformRestore| super::super::PlannedRestore {
        gap: DEFAULT_OFFSET_GAP,
        planned_at_millis: felix_common::clock::wall_millis(),
        request,
    };
    let why = super::super::restore_at(&planned(request.clone()), &shard()).unwrap_err();
    assert!(why.contains("--accept-short-gap"), "{why}");
    request.accept_short_gap = true;
    assert!(super::super::restore_at(&planned(request), &shard()).is_ok());
}

/// A point that does not name the shard, names another incarnation of it,
/// or ends where the copies' base does not, blocks the shard with a reason.
#[test]
fn a_restore_that_does_not_match_the_shard_is_blocked() {
    let now = Instant::now();
    let mut other = restore(5, 3, None);
    other.shards[0].key.shard = 1;
    for (restore, says) in [
        (other, "does not name this shard"),
        (restore(5, 2, None), "at incarnation 2; the shard is at 3"),
        (restore(4, 3, None), "not at the backup point's 4"),
    ] {
        let (plans, id) = restore_plan(now, restore);
        let view = plans.view(&id, now).unwrap();
        let shard = &view.shards[0];
        assert_eq!(shard.state, "blocked", "{shard:?}");
        let reason = shard.reason.clone().unwrap_or_default();
        assert!(reason.contains(says), "{reason}");
        assert_eq!(plans.apply(&id, &[], now), Ok(0));
    }
}

#[test]
fn a_short_gap_is_refused_unless_accepted() {
    let mut short = restore(5, 3, Some(MIN_OFFSET_GAP - 1));
    assert!(
        short
            .refused()
            .is_some_and(|why| why.contains("accept_short_gap"))
    );
    short.accept_short_gap = true;
    assert_eq!(short.refused(), None);
    assert_eq!(restore(5, 3, Some(MIN_OFFSET_GAP)).refused(), None);
    assert_eq!(restore(5, 3, None).refused(), None);
}

/// The post-stop compare refuses an index plan when a copy now holds offsets
/// past its indexes, the way the survey does: the gate the plan read may have
/// been stale.
#[test]
fn a_stop_that_reads_offsets_past_indexes_does_not_write_an_index_plan() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    assert_eq!(plans.apply(&id, &[], now), Ok(1));
    answer_all(&plans, now, SurveyKind::Stop, |node, probes| {
        let mut read = whole(node, probes);
        read.next_offset = Some(500);
        read
    });
    assert!(plans.take_due().is_empty(), "nothing is written");
    let view = apply_state(&plans, &id, now);
    assert_eq!(view.state, "changed", "{view:?}");
}

/// A standalone store's port at a chosen metadata level, whose writes can
/// be made to run out their budget, as a group's do with no quorum.
struct AtLevel {
    store: std::sync::Arc<InMemoryStore>,
    level: u16,
    /// How many more times the level is known. After that some member has
    /// not answered.
    known: std::sync::atomic::AtomicUsize,
    no_quorum: std::sync::atomic::AtomicBool,
    /// Whether the last epoch start carried `settle_target`. The join floor
    /// here settles either way, so the record does not tell.
    settles: std::sync::atomic::AtomicBool,
}

impl AtLevel {
    fn new(store: std::sync::Arc<InMemoryStore>, level: u16) -> Self {
        Self {
            store,
            level,
            known: usize::MAX.into(),
            no_quorum: Default::default(),
            settles: Default::default(),
        }
    }

    fn known_for(self, reads: usize) -> Self {
        Self {
            known: reads.into(),
            ..self
        }
    }
}

#[async_trait::async_trait]
impl Propose for AtLevel {
    async fn group_level(&self) -> crate::store::StoreResult<u16> {
        Ok(self.level)
    }
    async fn propose(
        &self,
        command: crate::store::raft::command::MetaCommand,
    ) -> crate::store::StoreResult<crate::store::raft::command::MetaResponse> {
        self.propose_at(self.level, command).await
    }
    async fn propose_at(
        &self,
        level: u16,
        command: crate::store::raft::command::MetaCommand,
    ) -> crate::store::StoreResult<crate::store::raft::command::MetaResponse> {
        if self.no_quorum.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(crate::store::StoreError::Unexpected(anyhow::Error::new(
                crate::raft::NoQuorum::for_test(),
            )));
        }
        if let crate::store::raft::command::MetaCommand::StartReformedEpoch {
            settle_target, ..
        } = &command
        {
            self.settles
                .store(*settle_target, std::sync::atomic::Ordering::SeqCst);
        }
        Propose::propose_at(&*self.store, level, command).await
    }
    async fn needs_identity(&self, level: u16) -> crate::store::StoreResult<bool> {
        Propose::needs_identity(&*self.store, level).await
    }
    async fn cluster_version(&self) -> u16 {
        self.level
    }
    async fn cluster_version_if_known(&self) -> Option<u16> {
        use std::sync::atomic::Ordering::SeqCst;
        self.known
            .try_update(SeqCst, SeqCst, |left| left.checked_sub(1))
            .is_ok()
            .then_some(self.level)
    }
    async fn joint_fence(&self) -> crate::store::StoreResult<bool> {
        Propose::joint_fence(&*self.store).await
    }
    fn in_group(&self) -> bool {
        true
    }
    async fn ask_leader(
        &self,
        request: crate::store::raft::soft_state::LeaderRequest,
    ) -> crate::store::StoreResult<Option<crate::store::raft::command::MetaResponse>> {
        Propose::ask_leader(&*self.store, request).await
    }
    fn overlay(&self, node: crate::model::Node) -> crate::model::Node {
        node
    }
    async fn health(&self) -> crate::store::StoreResult<()> {
        Ok(())
    }
    fn is_durable(&self) -> bool {
        false
    }
    fn backend_name(&self) -> &'static str {
        "at-level"
    }
    async fn group_identity(
        &self,
    ) -> crate::store::StoreResult<crate::store::identity::GroupIdentity> {
        Propose::group_identity(&*self.store).await
    }
    async fn import_state(
        &self,
        state: crate::store::export::ExportedState,
        overwrite: bool,
    ) -> crate::store::StoreResult<crate::store::ImportOutcome> {
        Propose::import_state(&*self.store, state, overwrite).await
    }
    async fn waive_lost(
        &self,
        members: BTreeSet<u64>,
        reason: String,
    ) -> crate::store::StoreResult<()> {
        Propose::waive_lost(&*self.store, members, reason).await
    }
    fn jti_floor(&self) -> i64 {
        Propose::jti_floor(&*self.store)
    }
}

/// A store holding [`shard`] at its stream's incarnation, and a plan for it
/// applied through the stop round, so its epoch write is due. The plan is
/// marked (the record names no first voters), so the shard is named.
async fn due_on_a_store(level: u16, now: Instant) -> (AtLevel, ReformPlans, String, ShardKey) {
    use crate::model::*;
    let state = std::sync::Arc::new(InMemoryStore::new(crate::store::StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    }));
    let store = crate::store::MetadataStore::standalone(std::sync::Arc::clone(&state));
    let mut shard = shard();
    let key = shard.key.clone();
    store
        .create_tenant(Tenant {
            tenant_id: key.tenant_id.clone(),
            display_name: "t".to_string(),
        })
        .await
        .expect("tenant");
    store
        .create_namespace(Namespace {
            tenant_id: key.tenant_id.clone(),
            namespace: key.namespace.clone(),
            display_name: "ns".to_string(),
        })
        .await
        .expect("namespace");
    let stream = store
        .create_stream(Stream {
            tenant_id: key.tenant_id.clone(),
            namespace: key.namespace.clone(),
            stream: key.stream.clone(),
            kind: StreamKind::Stream,
            shards: 1,
            replication_factor: 3,
            retention: RetentionPolicy {
                max_age_seconds: None,
                max_size_bytes: None,
            },
            consistency: ConsistencyLevel::Leader,
            delivery: DeliveryGuarantee::AtMostOnce,
            durable: true,
            region: None,
            routing: Default::default(),
            incarnation: 0,
            mount: None,
        })
        .await
        .expect("stream");
    for (id, port) in [("a", 7001), ("b", 7002), ("c", 7003)] {
        store
            .register_node(crate::store::contract::nodes::node(id, port))
            .await
            .expect("register");
    }
    let incarnation = stream.incarnation;
    shard.incarnation = incarnation;
    shard.raft.seed_mut().as_mut().unwrap().incarnation = incarnation;
    shard.raft.ordered_mut().as_mut().unwrap().incarnation = incarnation;
    let shard = store.put_shard_assignment(shard).await.expect("put");

    let read = move |_: &str, probes: &BTreeSet<u64>| {
        let mut read = copy(&LOG, Some(4), Some(2), probes);
        read.epoch = Some((incarnation, Vec::new()));
        read
    };
    let plans = ReformPlans::default();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    answer_all(&plans, now, SurveyKind::Survey, read);
    assert_eq!(plans.apply(&id, std::slice::from_ref(&key), now), Ok(1));
    answer_all(&plans, now, SurveyKind::Stop, read);
    (AtLevel::new(state, level), plans, id, key)
}

/// Below the level that keeps a base's offsets the write leaves them out.
/// A request dropped after that write committed hands it back, and the
/// retry, refused because the epoch moved, still reads it as written.
#[tokio::test]
async fn a_retried_write_below_the_offsets_level_reads_as_written() {
    let now = Instant::now();
    let level = crate::store::raft::RAFT_EPOCH_OFFSETS_LEVEL - 1;
    let (port, plans, id, key) = due_on_a_store(level, now).await;
    let first = plans.take_due();
    assert!(
        first[0].start.base.first_offset.is_some(),
        "the plan has offsets to leave out"
    );
    writes::start_reformed_epoch(&port.store, &port, &key, first[0].start.clone())
        .await
        .expect("the first write commits");
    drop(first);

    write_due(&plans, &port.store, &port).await;
    let view = apply_state(&plans, &id, now);
    assert_eq!(
        (view.state.as_str(), view.epoch),
        ("starting", Some(1)),
        "{view:?}"
    );
}

/// A write that ran out its budget may still commit, so it is not failed:
/// the next request writes it again.
#[tokio::test]
async fn a_write_with_an_unknown_outcome_is_due_again() {
    let now = Instant::now();
    let (port, plans, id, _) = due_on_a_store(u16::MAX, now).await;
    port.no_quorum
        .store(true, std::sync::atomic::Ordering::SeqCst);
    write_due(&plans, &port.store, &port).await;
    let view = apply_state(&plans, &id, now);
    assert_eq!(view.state, "writing", "{view:?}");

    port.no_quorum
        .store(false, std::sync::atomic::Ordering::SeqCst);
    write_due(&plans, &port.store, &port).await;
    let view = apply_state(&plans, &id, now);
    assert_eq!(
        (view.state.as_str(), view.epoch),
        ("starting", Some(1)),
        "{view:?}"
    );
}

/// Apply `plan_id` the way a request does, before any epoch write.
async fn ask_apply(
    plans: &ReformPlans,
    port: &AtLevel,
    plan_id: &str,
    key: &ShardKey,
) -> crate::store::reform::ReformReply {
    let request = crate::store::reform::ReformRequest::Apply {
        plan_id: plan_id.to_string(),
        accept_loss: vec![key.clone()],
    };
    crate::store::reform::answer(plans, &port.store, port, request)
        .await
        .expect("answered")
}

/// Set the copy id recorded for `c` beside a target that names copy 1 of
/// each broker.
async fn holds_copy_of_c(port: &AtLevel, key: &ShardKey, copy: u64) -> ShardAssignment {
    let mut state = port.store.export_state().await;
    let (_, shard) = state
        .shards
        .iter_mut()
        .find(|(held, _)| held == key)
        .expect("shard");
    let mut members: BTreeMap<String, u64> = NODES.map(|node| (node.to_string(), 1)).into();
    *shard.raft.target_mut() = Some(crate::model::RaftTarget {
        counter: 1,
        members: members.clone(),
    });
    members.insert("c".to_string(), copy);
    *shard.raft.copy_ids_mut() = members;
    let shard = shard.clone();
    port.store.import_state(state).await.expect("import");
    shard
}

/// A surveyed plan for a shard on {a, b, c} whose `c` reopened under copy
/// id 9, which the target does not name yet.
async fn planned_with_an_outdated_target(level: u16) -> (AtLevel, ReformPlans, String, ShardKey) {
    let now = Instant::now();
    let (port, _, _, key) = due_on_a_store(level, now).await;
    let shard = holds_copy_of_c(&port, &key, 9).await;
    let incarnation = shard.incarnation;
    let plans = ReformPlans::default();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    answer_all(&plans, now, SurveyKind::Survey, reads_at(incarnation));
    (port, plans, id, key)
}

fn reads_at(
    incarnation: u64,
) -> impl Fn(&str, &BTreeSet<u64>) -> felix_storage::raft_copy::WireCopy {
    move |_, probes| {
        let mut read = copy(&LOG, Some(4), Some(2), probes);
        read.epoch = Some((incarnation, Vec::new()));
        read
    }
}

fn asked(plans: &ReformPlans) -> usize {
    NODES
        .iter()
        .map(|node| plans.surveys_for(node, Instant::now()).len())
        .sum()
}

/// An apply asks no copy to stop while some control-plane member's level is
/// unknown, and says so. The same plan applies once it is known.
#[tokio::test]
async fn an_apply_at_an_unknown_level_stops_no_copy() {
    use crate::store::reform::ReformReply;
    let (port, plans, id, key) = planned_with_an_outdated_target(u16::MAX).await;
    let port = port.known_for(0);
    let reply = ask_apply(&plans, &port, &id, &key).await;
    assert!(
        matches!(&reply, ReformReply::NotApplied { reason } if reason.contains("has not answered")),
        "{reply:?}"
    );
    assert_eq!(asked(&plans), 0, "no copy is asked to stop");

    let port = port.known_for(usize::MAX);
    let reply = ask_apply(&plans, &port, &id, &key).await;
    assert!(
        matches!(reply, ReformReply::Applied { applying: 1 }),
        "{reply:?}"
    );
}

/// A shard whose epoch needs a new target is refused before the stop while a
/// registered broker has not acknowledged the placement incarnation. The
/// refusal names the broker, and once it acknowledged the same plan applies
/// and writes the target.
#[tokio::test]
async fn an_apply_waits_for_acknowledgements_before_the_stop() {
    use crate::store::reform::ReformReply;
    let (port, plans, id, key) = planned_with_an_outdated_target(u16::MAX).await;
    let ack = |node: &'static str, incarnation| {
        let store = std::sync::Arc::clone(&port.store);
        async move {
            let node_incarnation = store.get_node(node).await.expect("node").status.incarnation;
            let heard = crate::model::PlacementAck {
                incarnation,
                node_incarnation,
            };
            assert!(store.record_placement_ack(node, heard).await.expect("ack"));
        }
    };
    ack("a", 1).await;
    let current = port.store.placement_incarnation().await.expect("current");
    ack("a", current).await;
    ack("b", current).await;
    let reply = ask_apply(&plans, &port, &id, &key).await;
    assert!(
        matches!(reply, ReformReply::Applied { applying: 0 }),
        "{reply:?}"
    );
    let line = apply_state(&plans, &id, Instant::now());
    let why = line.reason.unwrap_or_default();
    assert_eq!(line.state, "failed", "{why}");
    assert!(
        why.starts_with("no copy was asked to stop: c has not"),
        "{why}"
    );
    assert_eq!(asked(&plans), 0, "no copy is asked to stop");

    ack("c", current).await;
    let reply = ask_apply(&plans, &port, &id, &key).await;
    assert!(
        matches!(reply, ReformReply::Applied { applying: 1 }),
        "{reply:?}"
    );
    let shard = port.store.get_shard_assignment(&key).await.expect("shard");
    let now = Instant::now();
    answer_all(&plans, now, SurveyKind::Stop, reads_at(shard.incarnation));
    write_due(&plans, &port.store, &port).await;
    assert_eq!(apply_state(&plans, &id, now).state, "starting");
    let written = port.store.get_shard_assignment(&key).await.expect("shard");
    let target = written.raft.target().expect("target");
    assert_eq!(target.members.get("c"), Some(&9));
}

/// Below the level that writes the epoch's target, a shard that needs a new
/// one is refused before the stop, since its epoch could never get it. One
/// whose target names the copies held applies as before.
#[tokio::test]
async fn an_apply_below_the_target_level_refuses_only_a_shard_that_needs_one() {
    use crate::store::reform::ReformReply;
    let level = REFORM_TARGET_LEVEL - 1;
    let (port, plans, id, key) = planned_with_an_outdated_target(level).await;
    let reply = ask_apply(&plans, &port, &id, &key).await;
    assert!(
        matches!(reply, ReformReply::Applied { applying: 0 }),
        "{reply:?}"
    );
    let line = apply_state(&plans, &id, Instant::now());
    let why = line.reason.unwrap_or_default();
    assert!(why.contains(crate::store::UPGRADE_HINT), "{why}");
    assert_eq!(asked(&plans), 0, "no copy is asked to stop");

    holds_copy_of_c(&port, &key, 1).await;
    let reply = ask_apply(&plans, &port, &id, &key).await;
    assert!(
        matches!(reply, ReformReply::Applied { applying: 1 }),
        "{reply:?}"
    );
}

/// The level is read once per start. Read again, it could turn unknown in
/// between, and the epoch would start with the old group's target.
#[tokio::test]
async fn an_epoch_start_never_drops_its_target_on_a_level_it_lost() {
    use crate::store::contract::{reform_epochs::reopened_under_new_copy_ids, shards};
    let config = crate::store::StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    };
    let state = std::sync::Arc::new(InMemoryStore::new(config).with_shard_engine("raft"));
    let store = crate::store::MetadataStore::standalone(std::sync::Arc::clone(&state));
    shards::seed(&store).await;
    let (held, plan) = reopened_under_new_copy_ids(&store).await;

    let port = AtLevel::new(std::sync::Arc::clone(&state), REFORM_TARGET_LEVEL).known_for(0);
    let refused = writes::start_reformed_epoch(&port.store, &port, &held.key, plan.clone()).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(why)) if why.contains("has not answered")),
        "{refused:?}"
    );
    assert_eq!(state.get_shard_assignment(&held.key).await.unwrap(), held);

    let port = AtLevel::new(std::sync::Arc::clone(&state), REFORM_TARGET_LEVEL).known_for(1);
    let written = writes::start_reformed_epoch(&port.store, &port, &held.key, plan)
        .await
        .expect("epoch 1");
    assert!(port.settles.load(std::sync::atomic::Ordering::SeqCst));
    assert!(!written.target_outdated(), "{:?}", written.raft.target());
}

#[tokio::test]
async fn an_apply_below_level_61_stops_no_copy_when_offset_differs_from_index() {
    use crate::store::reform::ReformReply;
    let level = crate::store::raft::RAFT_EPOCH_OFFSETS_LEVEL - 1;
    let now = Instant::now();
    let (port, plans, id, key) = due_on_a_store(level, now).await;
    // Recreate a surveyed plan whose first_offset != first_index.
    let shard = port.store.get_shard_assignment(&key).await.expect("shard");
    let incarnation = shard.incarnation;
    let plans2 = ReformPlans::default();
    let id2 = plans2.create(
        ReformScope::Cluster,
        None,
        &[shard],
        &BTreeSet::new(),
        true,
        false,
        now,
    );
    for node in NODES {
        for survey in plans2.surveys_for(node, now) {
            let mut read = whole(node, &survey.probes);
            read.epoch = Some((incarnation, Vec::new()));
            read.reserved = Some(50);
            read.reserved_offset = Some(20);
            let mut ans = answer(&survey, read);
            ans.features = BTreeSet::from([super::super::OFFSETS.to_string()]);
            plans2.record(node, vec![ans], now);
        }
    }
    let view2 = plans2.view(&id2, now).expect("plan");
    let planned = view2.shards[0].plan.as_ref().expect("planned");
    assert_ne!(
        planned.first_offset,
        Some(planned.first_index),
        "{planned:?}"
    );
    let reply = ask_apply(&plans2, &port, &id2, &key).await;
    assert!(
        matches!(reply, ReformReply::Applied { applying: 0 }),
        "{reply:?}"
    );
    let line = apply_state(&plans2, &id2, now);
    assert_eq!(line.state, "failed");
    let why = line.reason.unwrap_or_default();
    assert!(why.contains("metadata version 60"), "{why}");
    assert!(why.contains("version 61"), "{why}");
    assert_eq!(asked(&plans2), 0, "no copy is asked to stop");
    // Silence unused bindings from initial setup.
    let _ = (plans, id);
}

#[tokio::test]
async fn a_level_drop_to_63_before_write_due_refuses_an_outdated_target() {
    use crate::store::reform::ReformReply;
    let now = Instant::now();
    let (port, plans, id, key) = planned_with_an_outdated_target(REFORM_TARGET_LEVEL).await;
    let reply = ask_apply(&plans, &port, &id, &key).await;
    assert!(
        matches!(reply, ReformReply::Applied { applying: 1 }),
        "{reply:?}"
    );
    let shard = port.store.get_shard_assignment(&key).await.expect("shard");
    answer_all(&plans, now, SurveyKind::Stop, reads_at(shard.incarnation));
    let lowered = AtLevel::new(std::sync::Arc::clone(&port.store), REFORM_TARGET_LEVEL - 1);
    write_due(&plans, &lowered.store, &lowered).await;
    let view = apply_state(&plans, &id, now);
    assert_eq!(view.state, "failed", "{view:?}");
    let why = view.reason.unwrap_or_default();
    assert!(why.contains("metadata version 64"), "{why}");
    assert_eq!(
        port.store
            .get_shard_assignment(&key)
            .await
            .expect("shard")
            .group_epoch(),
        0
    );
}

#[test]
fn an_unreadable_stop_answer_fails_without_waiting_and_is_not_called_silent() {
    let now = Instant::now();
    let (plans, id) = planned(now, whole);
    assert_eq!(plans.apply(&id, &[], now), Ok(1));
    for node in ["a", "b"] {
        for survey in plans.surveys_for(node, now) {
            assert_eq!(
                plans.record(
                    node,
                    vec![answer(&survey, whole(node, &survey.probes))],
                    now
                ),
                (1, 0)
            );
        }
    }
    for survey in plans.surveys_for("c", now) {
        let bad = ReformAnswer {
            plan_id: survey.plan_id,
            kind: survey.kind,
            round: survey.round,
            key: survey.key,
            report: felix_storage::raft_copy::WireReport::unreadable("io error"),
            features: BTreeSet::new(),
        };
        assert_eq!(plans.record("c", vec![bad], now), (1, 0));
    }
    assert!(plans.surveys_for("c", now).is_empty());
    let view = apply_state(&plans, &id, now);
    assert_eq!(view.state, "failed");
    let why = view.reason.unwrap_or_default();
    assert!(
        why.contains("c could not stop or read its copy (io error)"),
        "{why}"
    );
    assert!(!why.contains("did not stop"), "{why}");
}
