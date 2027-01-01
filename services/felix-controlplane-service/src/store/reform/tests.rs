//! Re-form plans surveyed from emulated brokers.
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use felix_storage::raft_copy::{REPORT_VERSION, WireCopy, WireReport};

use super::*;
use crate::model::RaftGroupRecord;
use crate::model::{PlacedInEpoch, RaftOrdered, RaftSeed, RaftTarget, ShardKind, ShardState};

fn set(nodes: &[&str]) -> BTreeSet<String> {
    nodes.iter().map(|n| n.to_string()).collect()
}

/// A Raft shard at incarnation 3, epoch 0, formed on {a, b, c} under copy
/// id 1 each, with no leader.
pub(crate) fn shard() -> ShardAssignment {
    let members: BTreeMap<String, u64> =
        ["a", "b", "c"].iter().map(|n| (n.to_string(), 1)).collect();
    ShardAssignment {
        key: ShardKey {
            tenant_id: "t1".to_string(),
            namespace: "payments".to_string(),
            stream: "orders".to_string(),
            shard: 0,
            kind: ShardKind::Stream,
        },
        leader: "a".to_string(),
        replicas: vec!["b".to_string(), "c".to_string()],
        generation: 7,
        state: ShardState::Active,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 3,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: Some(PlacedInEpoch {
            epoch: 0,
            brokers: set(&["a", "b", "c"]),
        }),
        switch: None,
        raft: RaftGroupRecord::default()
            .with_copy_ids(members.clone())
            .with_target(Some(RaftTarget {
                counter: 1,
                members: members.clone(),
            }))
            .with_seed(Some(RaftSeed {
                incarnation: 3,
                epoch: 0,
                members: members.clone(),
                starts: Default::default(),
            }))
            .with_ordered(Some(RaftOrdered {
                incarnation: 3,
                epoch: 0,
                targets: vec![RaftTarget {
                    counter: 1,
                    members,
                }],
                lost: false,
            })),
    }
}

/// A copy with entries of these terms at `0..`, read at `probes`.
pub(crate) fn copy(
    terms: &[u64],
    committed: Option<u64>,
    vote: Option<u64>,
    probes: &BTreeSet<u64>,
) -> WireCopy {
    WireCopy {
        path: "shard".to_string(),
        copy: Some(1),
        epoch: Some((3, Vec::new())),
        last: terms.last().map(|t| (*t, terms.len() as u64 - 1)),
        next_offset: None,
        purged: None,
        committed,
        vote,
        reserved: None,
        reserved_offset: None,
        floor: None,
        rotated_by: None,
        terms: probes
            .iter()
            .map(|i| (*i, terms.get(*i as usize).copied()))
            .collect(),
        ends: Default::default(),
    }
}

fn report(current: WireCopy) -> WireReport {
    WireReport {
        version: REPORT_VERSION,
        leads: false,
        names: set(&["a", "b", "c"]),
        memberships: Some(Vec::new()),
        current,
        kept: Vec::new(),
        unreadable: None,
    }
}

pub(crate) fn answer(survey: &ReformSurvey, current: WireCopy) -> ReformAnswer {
    ReformAnswer {
        plan_id: survey.plan_id.clone(),
        kind: survey.kind,
        round: survey.round,
        key: survey.key.clone(),
        report: report(current),
        features: BTreeSet::new(),
    }
}

/// Each broker answers every survey it is asked, with the copy `read`
/// gives for the probes, until none is left. Returns every survey asked.
fn survey(
    plans: &ReformPlans,
    now: Instant,
    read: impl Fn(&str, &BTreeSet<u64>) -> WireCopy,
) -> Vec<ReformSurvey> {
    let mut asked = Vec::new();
    for _ in 0..MAX_ROUNDS {
        let mut any = false;
        for node in ["a", "b", "c"] {
            for survey in plans.surveys_for(node, now) {
                any = true;
                let answer = answer(&survey, read(node, &survey.probes));
                assert_eq!(plans.record(node, vec![answer], now), (1, 0));
                asked.push(survey);
            }
        }
        if !any {
            break;
        }
    }
    asked
}

pub(crate) const LOG: [u64; 5] = [1, 1, 2, 2, 2];

#[test]
fn every_broker_readable_plans_an_unmarked_reform() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    assert_eq!(plans.view(&id, now).unwrap().state, "surveying");

    let asked = survey(&plans, now, |_, probes| {
        copy(&LOG, Some(4), Some(2), probes)
    });
    let rounds: BTreeSet<u32> = asked.iter().map(|s| s.round).collect();
    assert!(rounds.len() <= 3, "converges in three rounds: {rounds:?}");

    let view = plans.view(&id, now).unwrap();
    assert_eq!(view.state, "done");
    let shard = &view.shards[0];
    assert_eq!(shard.state, "reform", "{shard:?}");
    let plan = shard.plan.as_ref().unwrap();
    assert_eq!(plan.marked, None, "the seed vouches for every vote");
    assert!(!plan.needs_accept_loss);
    assert_eq!(plan.base_last.map(|b| b.0), Some(4));
    assert!(plan.dropped.is_empty());
    assert_eq!(plan.voters.len(), 3);
}

/// Relaxed fsync, power cut on b and c: their logs and votes are gone, so
/// the only copy left cannot vouch past its saved commit.
#[test]
fn a_lost_majority_is_marked_and_names_what_may_be_lost() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    survey(&plans, now, |node, probes| match node {
        "a" => copy(&LOG, Some(1), Some(2), probes),
        _ => copy(&[], None, None, probes),
    });

    let view = plans.view(&id, now).unwrap();
    let shard = &view.shards[0];
    assert_eq!(shard.state, "reform", "{shard:?}");
    let plan = shard.plan.as_ref().unwrap();
    assert!(plan.marked.is_some(), "{plan:?}");
    assert!(plan.needs_accept_loss);
    assert_eq!(
        plan.base_last.map(|b| b.0),
        Some(1),
        "cut to the saved commit"
    );
    assert_eq!(plan.dropped, vec![("a".to_string(), 2, 4)]);
}

#[test]
fn an_answer_for_another_round_or_broker_is_ignored() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    let first = plans.surveys_for("a", now).remove(0);
    let full = |probes: &BTreeSet<u64>| copy(&LOG, Some(4), Some(2), probes);
    // The saved commit is below a's last entry, so the first round, asked
    // at no index, cannot read the base's term and a second asks it.
    let read = |node: &str, probes: &BTreeSet<u64>| match node {
        "a" => copy(&LOG, Some(1), Some(2), probes),
        _ => copy(&[], None, None, probes),
    };
    let mut next_round = first.clone();
    next_round.round += 1;
    // Not a placed broker, and not this round.
    assert_eq!(
        plans.record("d", vec![answer(&first, full(&first.probes))], now),
        (0, 1)
    );
    assert_eq!(
        plans.record("a", vec![answer(&next_round, full(&first.probes))], now),
        (0, 1)
    );
    // Once the round moves on, an answer to the old one is never planned with.
    let asked = survey(&plans, now, read);
    assert!(
        asked.iter().any(|s| s.round > first.round),
        "needs a second round"
    );
    assert_eq!(
        plans.record("a", vec![answer(&first, full(&first.probes))], now),
        (0, 1)
    );
    assert_eq!(plans.view(&id, now).unwrap().shards[0].state, "reform");
}

#[test]
fn a_broker_that_never_answers_blocks_its_shard() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    for node in ["a", "b"] {
        for survey in plans.surveys_for(node, now) {
            let answer = answer(&survey, copy(&LOG, Some(4), Some(2), &survey.probes));
            plans.record(node, vec![answer], now);
        }
    }
    let view = plans.view(&id, now).unwrap();
    assert_eq!(view.state, "surveying");
    assert_eq!(view.shards[0].waiting_on, vec!["c".to_string()]);
    let later = now + ROUND_TIMEOUT + Duration::from_secs(1);
    let shard = &plans.view(&id, later).unwrap().shards[0];
    assert_eq!(shard.state, "blocked");
    assert!(
        shard.reason.as_ref().unwrap().contains("c did not answer"),
        "{shard:?}"
    );
}

#[test]
fn a_report_of_another_version_is_ignored() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    let survey = plans.surveys_for("a", now).remove(0);
    let mut answer = answer(&survey, copy(&LOG, Some(4), Some(2), &survey.probes));
    answer.report.version += 1;
    assert_eq!(plans.record("a", vec![answer], now), (0, 1));
}

/// A plan is this member's soft state: another member, or this one after
/// a restart, knows nothing of it, and brokers are asked nothing.
#[test]
fn another_member_has_no_plan() {
    let leader = ReformPlans::default();
    let now = Instant::now();
    let id = leader.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    let next = ReformPlans::default();
    assert!(next.view(&id, now).is_none());
    assert!(next.surveys_for("a", now).is_empty());
}

#[test]
fn a_node_scope_covers_only_shards_placed_on_it() {
    let mut elsewhere = shard();
    elsewhere.key.shard = 1;
    elsewhere.placed.as_mut().unwrap().brokers = set(&["d", "e", "f"]);
    let picked = in_scope(vec![shard(), elsewhere], &ReformScope::Node("a".into()));
    assert_eq!(picked.len(), 1);
    assert_eq!(picked[0].key.shard, 0);
}

/// A cache shard on a Raft cluster runs a group too, so a plan covers it
/// and surveys its brokers like a stream shard's (#2978).
#[test]
fn a_raft_cache_shard_is_planned_like_a_stream_shard() {
    let mut cache = shard();
    cache.key.kind = ShardKind::Cache;
    let picked = in_scope(vec![cache.clone()], &ReformScope::Cluster);
    assert_eq!(picked.len(), 1, "the cache shard is in scope");

    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &picked,
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    let asked = survey(&plans, now, |_, probes| {
        copy(&LOG, Some(4), Some(2), probes)
    });
    assert!(asked.iter().all(|s| s.key.kind == ShardKind::Cache));
    let view = plans.view(&id, now).unwrap();
    let shard = &view.shards[0];
    assert_eq!(shard.state, "reform", "{shard:?}");
    assert_eq!(shard.plan.as_ref().unwrap().voters.len(), 3);
}

/// Finalizing skips a broker that is down, and one rolled back after it
/// still answers surveys. A shard plans in offsets only when the fleet
/// finalized `raft_reform_offsets` and every broker it asks answered that it
/// has the feature; a broker declared dead is not asked.
#[test]
fn a_plan_uses_offset_bounds_only_when_every_asked_answer_has_them() {
    let offsets = |finalized: bool, having: &[&str], dead: &[&str]| {
        let plans = ReformPlans::default();
        let now = Instant::now();
        plans.create(
            ReformScope::Cluster,
            None,
            &[shard()],
            &set(dead),
            finalized,
            false,
            now,
        );
        for node in ["a", "b", "c"] {
            for survey in plans.surveys_for(node, now) {
                let mut answer = answer(&survey, copy(&LOG, Some(4), Some(2), &survey.probes));
                if having.contains(&node) {
                    answer.features = set(&[OFFSETS]);
                }
                plans.record(node, vec![answer], now);
            }
        }
        let all = plans.plans.lock();
        let shard = &all[0].shards[0];
        shard
            .planned_record(&shard.offsets_from, &shard.reports)
            .expect("record")
            .offsets
    };
    assert!(!offsets(false, &["a", "b", "c"], &[]), "not finalized");
    assert!(offsets(true, &["a", "b", "c"], &[]));
    assert!(
        !offsets(true, &["a", "b"], &[]),
        "c's answer lacks raft_reform_offsets"
    );
    assert!(offsets(true, &["a", "b"], &["c"]), "c is declared dead");
}

/// **Once batch entries are finalized, a shard that cannot plan in offsets
/// is blocked, not planned by index.** A broker rolled back after
/// `raft_reform_offsets` was finalized would otherwise start the epoch's
/// offsets at its first index, below offsets the base's batch entries gave
/// out. With every answer in offsets the plan goes ahead.
#[test]
fn finalized_batch_entries_block_a_plan_that_is_not_in_offsets() {
    let planned = |having: &[&str]| {
        let plans = ReformPlans::default();
        let now = Instant::now();
        let id = plans.create(
            ReformScope::Cluster,
            None,
            &[shard()],
            &BTreeSet::new(),
            true,
            true,
            now,
        );
        for _ in 0..MAX_ROUNDS {
            for node in ["a", "b", "c"] {
                for survey in plans.surveys_for(node, now) {
                    let mut answer = answer(&survey, copy(&LOG, Some(4), Some(2), &survey.probes));
                    if having.contains(&node) {
                        answer.features = set(&[OFFSETS]);
                    }
                    plans.record(node, vec![answer], now);
                }
            }
        }
        let view = plans.view(&id, now).expect("plan");
        let shard = view.shards[0].clone();
        (shard.state, shard.reason)
    };
    let (state, reason) = planned(&["a", "b"]);
    assert_eq!(state, "blocked");
    let reason = reason.expect("why");
    assert!(reason.contains("raft_batch_entries"), "{reason}");
    assert!(
        reason.starts_with("c answered without raft_reform_offsets"),
        "{reason}"
    );
    let (state, reason) = planned(&["a", "b", "c"]);
    assert_eq!(state, "reform", "{reason:?}");
}

/// **A broker whose answer never arrives is named.** An operator restarts
/// a silent broker and upgrades one without the feature, so the reason says
/// which it is.
#[test]
fn a_silent_broker_is_named_when_batch_entries_block_the_plan() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        true,
        true,
        now,
    );
    for survey in plans.surveys_for("a", now) {
        let mut answer = answer(&survey, copy(&LOG, Some(4), Some(2), &survey.probes));
        answer.features = set(&[OFFSETS]);
        plans.record("a", vec![answer], now);
    }
    let later = now + ROUND_TIMEOUT + Duration::from_secs(1);
    let shard = &plans.view(&id, later).expect("plan").shards[0];
    assert_eq!(shard.state, "blocked");
    let reason = shard.reason.as_deref().expect("why");
    assert!(
        reason.starts_with("b, c did not answer the survey within 30 s; batch entries may exist"),
        "{reason}"
    );
    assert!(!reason.contains("answered without"), "{reason}");
}

/// **A plan made before batch entries were finalized does not settle by
/// index after it.** A request that finds the gate finalized marks every
/// open plan, so the rest of the survey blocks where an answer is not in
/// offsets, as a plan made after the gate does.
#[test]
fn a_plan_made_before_batch_entries_are_finalized_does_not_settle_by_index() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        true,
        false,
        now,
    );
    let answer_as = |node: &str, offsets: bool| {
        for survey in plans.surveys_for(node, now) {
            let mut answer = answer(&survey, copy(&LOG, Some(4), Some(2), &survey.probes));
            if offsets {
                answer.features = set(&[OFFSETS]);
            }
            plans.record(node, vec![answer], now);
        }
    };
    answer_as("a", true);
    answer_as("b", true);
    plans.batches_finalized();
    answer_as("c", false);
    let shard = plans.view(&id, now).expect("plan").shards[0].clone();
    assert_eq!(shard.state, "blocked", "{:?}", shard.reason);
    assert!(shard.reason.expect("why").contains("raft_batch_entries"));
}

/// **A plan that read a stale gate still refuses an index plan when a copy
/// holds offsets past its indexes.** A control plane leader that has not yet
/// applied the finalize creates plans with the gate off, so the reports
/// themselves are the evidence: an offset above its index exists only with
/// batch entries.
#[test]
fn offsets_past_indexes_block_a_plan_that_is_not_in_offsets() {
    let planned = |next_offset: Option<u64>, end: Option<u64>| {
        let plans = ReformPlans::default();
        let now = Instant::now();
        let id = plans.create(
            ReformScope::Cluster,
            None,
            &[shard()],
            &BTreeSet::new(),
            false,
            false,
            now,
        );
        for _ in 0..8 {
            for node in ["a", "b", "c"] {
                for survey in plans.surveys_for(node, now) {
                    let mut read = copy(&LOG, Some(4), Some(2), &survey.probes);
                    read.next_offset = next_offset;
                    if let Some(end) = end {
                        read.ends.insert(2, end);
                    }
                    plans.record(node, vec![answer(&survey, read)], now);
                }
            }
        }
        let shard = plans.view(&id, now).expect("plan").shards[0].clone();
        (shard.state, shard.reason)
    };
    let (state, reason) = planned(None, None);
    assert_eq!(state, "reform", "{reason:?}");
    let (state, _) = planned(Some(5), None);
    assert_eq!(
        state, "reform",
        "the offset after the last entry is its index plus one"
    );
    let (state, reason) = planned(Some(500), None);
    assert_eq!(state, "blocked");
    assert!(reason.expect("why").contains("past its indexes"));
    let (state, _) = planned(None, Some(900));
    assert_eq!(state, "blocked", "an entry that ends far above its index");
}

#[test]
fn a_silent_broker_and_one_without_offsets_are_both_named() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        true,
        true,
        now,
    );
    for survey in plans.surveys_for("a", now) {
        let mut answer = answer(&survey, copy(&LOG, Some(4), Some(2), &survey.probes));
        answer.features = set(&[OFFSETS]);
        plans.record("a", vec![answer], now);
    }
    for survey in plans.surveys_for("b", now) {
        let answer = answer(&survey, copy(&LOG, Some(4), Some(2), &survey.probes));
        plans.record("b", vec![answer], now);
    }
    let later = now + ROUND_TIMEOUT + Duration::from_secs(1);
    let shard = &plans.view(&id, later).expect("plan").shards[0];
    assert_eq!(shard.state, "blocked");
    let reason = shard.reason.as_deref().expect("why");
    assert!(
        reason.contains("c did not answer the survey within 30 s"),
        "{reason}"
    );
    assert!(
        reason.contains("b answered without raft_reform_offsets"),
        "{reason}"
    );
}

#[test]
fn an_unreadable_copy_settles_without_waiting_and_is_not_called_silent() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        false,
        false,
        now,
    );
    for node in ["a", "b"] {
        for survey in plans.surveys_for(node, now) {
            plans.record(
                node,
                vec![answer(
                    &survey,
                    copy(&LOG, Some(4), Some(2), &survey.probes),
                )],
                now,
            );
        }
    }
    for survey in plans.surveys_for("c", now) {
        let bad = ReformAnswer {
            plan_id: survey.plan_id,
            kind: survey.kind,
            round: survey.round,
            key: survey.key,
            report: WireReport::unreadable("permission denied"),
            features: BTreeSet::new(),
        };
        assert_eq!(plans.record("c", vec![bad], now), (1, 0));
    }
    assert!(plans.surveys_for("c", now).is_empty());
    let shard = &plans.view(&id, now).expect("plan").shards[0];
    assert_eq!(shard.state, "blocked");
    let reason = shard.reason.as_deref().expect("why");
    assert!(
        reason.contains("broker c could not read its copy: permission denied"),
        "{reason}"
    );
    assert!(!reason.contains("did not answer"), "{reason}");
}

#[test]
fn an_unreadable_copy_with_finalized_batches_is_named_separately() {
    let plans = ReformPlans::default();
    let now = Instant::now();
    let id = plans.create(
        ReformScope::Cluster,
        None,
        &[shard()],
        &BTreeSet::new(),
        true,
        true,
        now,
    );
    for survey in plans.surveys_for("a", now) {
        let mut answer = answer(&survey, copy(&LOG, Some(4), Some(2), &survey.probes));
        answer.features = set(&[OFFSETS]);
        plans.record("a", vec![answer], now);
    }
    for survey in plans.surveys_for("b", now) {
        let bad = ReformAnswer {
            plan_id: survey.plan_id,
            kind: survey.kind,
            round: survey.round,
            key: survey.key,
            report: WireReport::unreadable("crc mismatch"),
            features: BTreeSet::new(),
        };
        assert_eq!(plans.record("b", vec![bad], now), (1, 0));
    }
    let later = now + ROUND_TIMEOUT + Duration::from_secs(1);
    let shard = &plans.view(&id, later).expect("plan").shards[0];
    assert_eq!(shard.state, "blocked");
    let reason = shard.reason.as_deref().expect("why");
    assert!(
        reason.contains("c did not answer the survey within 30 s"),
        "{reason}"
    );
    assert!(
        reason.contains("b could not read its copy (crc mismatch)"),
        "{reason}"
    );
    assert!(!reason.contains("b, c did not answer"), "{reason}");
}
