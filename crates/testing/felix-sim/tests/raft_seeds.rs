//! Seeds of the Raft group simulation (`felix_sim::raft`).
//!
//! Built with `RUSTFLAGS="--cfg tokio_unstable"`, a seed replays its run
//! event for event. Without the flag `select!` is unseeded and two runs of a
//! seed can differ, so the pinned seeds (`raft_seed_*`) and
//! `each_raft_seed_runs_the_same_twice` are skipped; CI's `sim-seeds` job
//! runs them with it. `raft_seeds` is the batch: `FELIX_SIM_SEED_START` and
//! `FELIX_SIM_SEEDS` pick the seeds and `FELIX_SIM_CLOCKS=bounded` skews the
//! members' timers. `FELIX_SIM_WIPE=1` and `FELIX_SIM_RESTORE=1` add disk
//! faults: a member stopped, a shard directory or data root wiped or put
//! back, and the member started again. `FELIX_SIM_POWER_LOSS=1` or
//! `relaxed`, alone or with `FELIX_SIM_MAJORITY_CUT=1`, cut members' power
//! instead. `each_raft_seed_runs_the_same_twice` takes the same variables.

use std::time::Duration;

use felix_cluster::history::checker::{RegressCoverage, regress_coverage};
use felix_cluster::history::model::Action;
use felix_sim::raft::{ClaimsSetting, Clocks, Disks, RaftOutcome, RaftSimConfig, run_seed};
use felix_sim::run::first_difference;

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

// What a seed must exercise to count. Seeds 1-40 on 2 shards each had at
// least 9 terms led, 2400 live deliveries, 2600 acknowledged writes and 6
// faults. A read waits for the read barrier, and one the barrier refuses is
// not recorded, so reads run lower: 196 on seed 36 of
// raft-majority-cut-relaxed, whose shards close after the cut. The floors sit
// below that.
const MIN_DELIVERIES: usize = 500;
const MIN_ACKNOWLEDGED: usize = 1000;
const MIN_READS: usize = 200;
// A relaxed majority cut closes the shards early, so fewer reads fit.
const MIN_READS_MAJORITY_CUT_RELAXED: usize = 150;
const MIN_FAULTS: usize = 4;
// A run with groups: what two clients per shard are handed and ack.
const MIN_GROUP_DELIVERIES: usize = 300;
const MIN_GROUP_ACKS: usize = 200;
// Records the no-regress rule judged, in all, and on its own.
const MIN_GROUP_JUDGED: usize = 150;
// Seeds 1-16 in both claim settings judged at least 308 and dead-lettered at
// most 8.
const MIN_GROUP_JUDGED_ALONE: usize = 100;

/// Why `outcome` checked too little to mean anything, if it did.
fn vacuous(outcome: &RaftOutcome, shards: u32, disks: Disks) -> Option<String> {
    let history = &outcome.history;
    let reads = history
        .ops
        .iter()
        .filter(|op| matches!(op.action, Action::Read { .. }))
        .count();
    let faults = history
        .faults
        .iter()
        .filter(|f| {
            f.what != "heal" && !f.what.starts_with("save ") && !f.what.starts_with("skip ")
        })
        .count();
    // A disk fault waits for its shards to heal, so a group that never
    // heals would otherwise pass on link faults alone.
    let replaced = history
        .faults
        .iter()
        .filter(|f| f.what.starts_with("wipe ") || f.what.starts_with("restore "))
        .count()
        + outcome.power.cuts;
    let min_reads = if disks == Disks::MajorityCutRelaxed {
        MIN_READS_MAJORITY_CUT_RELAXED
    } else {
        MIN_READS
    };
    if outcome.terms_led <= shards as usize {
        Some(format!(
            "leadership never moved ({} terms led)",
            outcome.terms_led
        ))
    } else if outcome.terms_opened <= shards as usize {
        Some(format!(
            "no shard opened in a second term ({} terms opened)",
            outcome.terms_opened
        ))
    } else if outcome.deliveries.len() < MIN_DELIVERIES {
        Some(format!("{} live deliveries", outcome.deliveries.len()))
    } else if history.acknowledged() < MIN_ACKNOWLEDGED {
        Some(format!("{} acknowledged writes", history.acknowledged()))
    } else if reads < min_reads {
        Some(format!("{reads} reads"))
    } else if faults < MIN_FAULTS {
        Some(format!("{faults} faults"))
    } else if outcome.leases == Some(0) {
        Some("no member passed the lease check, so none was judged".into())
    } else if disks.together() && outcome.power.together == 0 {
        Some("no members lost power together".into())
    } else if disks != Disks::Off && replaced == 0 {
        let skipped: Vec<&str> = history
            .faults
            .iter()
            .filter(|f| f.what.starts_with("skip "))
            .map(|f| f.what.as_str())
            .collect();
        Some(format!(
            "no directory wiped or put back ({})",
            if skipped.is_empty() {
                "none tried".into()
            } else {
                skipped.join("; ")
            }
        ))
    } else {
        None
    }
}

/// Whether G2 judged enough records for a run to mean anything. Dead letters
/// end the ack chain, so they count toward the total, but never in place of
/// judged records: a group that dead-letters everything judges nothing.
fn too_little_judged(covered: RegressCoverage) -> Option<String> {
    if covered.judged < MIN_GROUP_JUDGED_ALONE
        || covered.judged + covered.dead_lettered < MIN_GROUP_JUDGED
    {
        return Some(format!(
            "the no-regress rule judged {} of {} records ({} reached by the ack chain, {} \
             dead-lettered)",
            covered.judged, covered.records, covered.chained, covered.dead_lettered
        ));
    }
    None
}

/// Why a run with consumer groups checked too little to mean anything, if
/// it did: the clients must have been handed and acked records, and every
/// shard's group must have drained.
fn vacuous_groups(outcome: &RaftOutcome, shards: u32) -> Option<String> {
    use felix_cluster::history::group::{GroupAction, GroupOutcome, Settle};
    let groups = &outcome.history.groups;
    let delivered: usize = groups.ops.iter().map(|op| op.delivered().len()).sum();
    let acked = groups
        .ops
        .iter()
        .filter(|op| {
            matches!(
                op.action,
                GroupAction::Settle {
                    settle: Settle::Ack,
                    outcome: GroupOutcome::Ok,
                    ..
                }
            )
        })
        .count();
    let covered = regress_coverage(&outcome.history);
    if delivered < MIN_GROUP_DELIVERIES {
        Some(format!("{delivered} group deliveries"))
    } else if acked < MIN_GROUP_ACKS {
        Some(format!("{acked} group acks"))
    } else if let Some(why) = too_little_judged(covered) {
        Some(why)
    } else if groups.drained.len() < shards as usize {
        Some(format!(
            "{} of {shards} groups drained",
            groups.drained.len()
        ))
    } else {
        None
    }
}

/// Run `seed` and say what failed, if anything did, with the whole outcome.
fn failure(
    seed: u64,
    clocks: Clocks,
    disks: Disks,
    leader_change: bool,
    groups: Option<ClaimsSetting>,
) -> Option<String> {
    checked(
        seed,
        RaftSimConfig {
            clocks,
            disks,
            leader_change,
            groups,
            ..RaftSimConfig::default()
        },
    )
    .err()
}

/// Run `seed` and hand back its outcome, or say what failed with the whole
/// outcome.
fn run_checked(
    seed: u64,
    clocks: Clocks,
    disks: Disks,
    leader_change: bool,
) -> Result<RaftOutcome, String> {
    checked(
        seed,
        RaftSimConfig {
            clocks,
            disks,
            leader_change,
            ..RaftSimConfig::default()
        },
    )
}

/// [`run_checked`] with the whole config.
fn checked(seed: u64, config: RaftSimConfig) -> Result<RaftOutcome, String> {
    let (clocks, disks, shards) = (config.clocks, config.disks, config.shards);
    let config_groups = config.groups;
    let outcome = run_seed(seed, config);
    println!("{outcome}");
    let why = if outcome.passed() {
        let groups = config_groups
            .and_then(|_| vacuous_groups(&outcome, shards))
            .or_else(|| vacuous(&outcome, shards, disks));
        groups.map(|why| format!("checked too little: {why}"))
    } else {
        Some(format!("failed: {}", outcome.first_failure()))
    };
    match why {
        Some(why) => Err(format!(
            "raft seed {seed} ({clocks:?}, {disks:?}) {why}\n{outcome}"
        )),
        None => Ok(outcome),
    }
}

fn check(seed: u64, clocks: Clocks, disks: Disks) -> RaftOutcome {
    run_checked(seed, clocks, disks, false).unwrap_or_else(|failure| panic!("{failure}"))
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_1() {
    check(1, Clocks::Off, Disks::Off);
}

/// A consumer group on each shard, claims in the leader's memory, then in
/// the log. The no-loss and no-regress rules judge the clients and the
/// drain.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_1_with_consumer_groups() {
    for claims in [ClaimsSetting::Leader, ClaimsSetting::Durable] {
        let config = RaftSimConfig {
            groups: Some(claims),
            ..RaftSimConfig::default()
        };
        if let Err(failure) = checked(1, config) {
            panic!("{claims:?} claims: {failure}");
        }
    }
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_2_with_skewed_timers() {
    check(2, Clocks::Bounded, Disks::Off);
}

/// Its faults leave the readers stuck behind refused barriers for long
/// stretches, which once left it under the read floor.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_628_keeps_reading_through_faults() {
    check(628, Clocks::Bounded, Disks::Off);
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_2_with_wipes() {
    check(2, Clocks::Off, Disks::Wipe);
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_1_with_restores() {
    check(1, Clocks::Off, Disks::Restore);
}

/// A leader elected just before the final reads had not opened its shard
/// yet, and the run reported no leader to read from. The final reads now
/// wait for an open leader like the recovery check does. The seed's cuts
/// also tear appends, so it shows torn tails are repaired on Raft.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_1233_with_power_loss() {
    let power = check(1233, Clocks::Off, Disks::PowerLoss).power;
    assert!(
        power.torn > 0 && power.repaired == power.torn,
        "no torn tail to judge, or one left unrepaired: {power:?}"
    );
}

#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_920_with_majority_cuts() {
    check(920, Clocks::Off, Disks::MajorityCut);
}

/// A simulation's brokers share this process, and so do the tests. A log
/// poisoned in one run must not make a later run's power cuts rotate copies,
/// as one process's poison does on every root it holds.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn a_failed_flush_leaves_a_later_runs_power_cuts_alone() {
    let config = RaftSimConfig {
        failed_flush: true,
        ..RaftSimConfig::default()
    };
    let poisoned = run_seed(1, config);
    assert!(poisoned.passed(), "{}", poisoned.first_failure());
    check(1233, Clocks::Off, Disks::PowerLoss);
}

/// One shard's directory wiped on a majority at once leaves no copy that
/// may vote under its old id, so the shard stalls until an operator
/// re-forms it (#2350). Nothing acknowledged is reported lost, the other
/// shard carries on, every wiped copy rotated, and the stall is the only
/// finding.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn a_majority_wipe_stalls_its_shard_and_loses_nothing() {
    let config = RaftSimConfig {
        disks: Disks::WipeMajority,
        nemesis: Duration::from_secs(20),
        leader_change: false,
        ..RaftSimConfig::default()
    };
    let outcome = run_seed(1, config);
    println!("{outcome}");
    assert!(
        outcome.report.violations.is_empty(),
        "{}",
        outcome.first_failure()
    );
    let stalled = "t/ns/s0: no leader acknowledged a write within 30s of the heal";
    assert!(outcome.findings.iter().any(|f| f == stalled), "{outcome}");
    let stall = |f: &str| {
        f == stalled
            || f == "t/ns/s0: no leader to take the final read from"
            // Members left at different points of the stalled log.
            || (f.starts_with("t/ns/s0: b") && f.ends_with(", or not the same ones"))
            || (f.starts_with("t/ns/s0: b")
                && f.ends_with(" still refuses reads 30s after the heal"))
    };
    let other: Vec<_> = outcome.findings.iter().filter(|f| !stall(f)).collect();
    assert!(other.is_empty(), "only s0 stalls: {other:?}");
    let majority = outcome.members / 2 + 1;
    let faults = |prefix: &str, what: &str| {
        let faults = outcome.history.faults.iter();
        faults
            .filter(|fault| fault.what.starts_with(prefix) && fault.what.contains(what))
            .count()
    };
    assert_eq!(faults("wipe ", "directory of t/ns/s0"), majority);
    assert_eq!(faults("t/ns/s0: ", "rotated its copy (Empty)"), majority);
}

/// A run that never finishes fails with a finding that says where it was,
/// and what the clients saw until then is still checked.
#[test]
fn a_run_past_its_virtual_bound_ends_with_a_finding() {
    let config = RaftSimConfig {
        run_limit: Duration::from_secs(20),
        ..RaftSimConfig::default()
    };
    let outcome = run_seed(1, config);
    println!("{outcome}");
    let stalled = "stalled: the run was still injecting faults after 20s of virtual time";
    assert_eq!(outcome.findings, [stalled]);
    assert!(outcome.report.violations.is_empty());
    assert!(outcome.history.acknowledged() > 100);
}

/// One member's flush fails while the faults run. The copy whose log it
/// poisoned stops, every shard still gets a leader that acknowledges a
/// write, nothing acknowledged is lost, and the member's other copy serves.
#[test]
fn a_failed_flush_stops_one_copy_and_the_group_carries_on() {
    for seed in [1, 2] {
        let config = RaftSimConfig {
            failed_flush: true,
            ..RaftSimConfig::default()
        };
        let outcome = run_seed(seed, config);
        println!("{outcome}");
        assert!(outcome.passed(), "{}", outcome.first_failure());
        let stopped: Vec<_> = outcome
            .history
            .faults
            .iter()
            .filter(|fault| fault.what.contains("a failed flush stopped"))
            .collect();
        assert_eq!(stopped.len(), 1, "one copy stops: {stopped:?}");
    }
}

/// `FELIX_SIM_GROUPS=leader` or `durable` runs a consumer group on each shard
/// with claims held that way.
fn groups() -> Option<ClaimsSetting> {
    match std::env::var("FELIX_SIM_GROUPS").as_deref() {
        Ok("leader") => Some(ClaimsSetting::Leader),
        Ok("durable") => Some(ClaimsSetting::Durable),
        _ => None,
    }
}

fn clocks() -> Clocks {
    match std::env::var("FELIX_SIM_CLOCKS").as_deref() {
        Ok("bounded") => Clocks::Bounded,
        _ => Clocks::Off,
    }
}

/// The disk faults the environment asks for, with the variables of the
/// hybrid's modes: `FELIX_SIM_POWER_LOSS=1` or `relaxed`, and
/// `FELIX_SIM_MAJORITY_CUT=1`, alone on fsync on commit.
fn disks() -> Disks {
    let set = |name: &str| std::env::var(name).is_ok_and(|value| value == "1");
    let power = std::env::var("FELIX_SIM_POWER_LOSS").ok();
    let relaxed = power.as_deref() == Some("relaxed");
    if set("FELIX_SIM_RESTORE") {
        Disks::Restore
    } else if set("FELIX_SIM_WIPE") {
        Disks::Wipe
    } else if set("FELIX_SIM_MAJORITY_CUT") {
        if relaxed {
            Disks::MajorityCutRelaxed
        } else {
            Disks::MajorityCut
        }
    } else if relaxed {
        Disks::RelaxedPowerLoss
    } else if power.as_deref() == Some("1") {
        Disks::PowerLoss
    } else {
        Disks::Off
    }
}

/// What the seed draws is the same in every run, even without a seeded
/// `select!`: the member count and every fault's time. Which member a leader
/// isolation hits can differ there, since the runs can differ in who leads.
#[test]
fn a_seed_draws_the_same_faults_twice() {
    let config = || RaftSimConfig {
        nemesis: Duration::from_secs(15),
        ..RaftSimConfig::default()
    };
    let (first, second) = (run_seed(3, config()), run_seed(3, config()));
    let times = |faults: &[felix_cluster::history::model::FaultEvent]| -> Vec<u64> {
        faults.iter().map(|fault| fault.at).collect()
    };
    assert!(first.history.faults.len() >= 4, "{first}");
    assert_eq!(first.members, second.members);
    assert_eq!(times(&first.history.faults), times(&second.history.faults));
}

/// Each seed, run twice in one process, is the same run event for event.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn each_raft_seed_runs_the_same_twice() {
    let start = env("FELIX_SIM_SEED_START", 1);
    let count = env("FELIX_SIM_SEEDS", 2);
    let mut differed = Vec::new();
    for seed in start..start + count {
        let config = || RaftSimConfig {
            clocks: clocks(),
            disks: disks(),
            groups: groups(),
            ..RaftSimConfig::default()
        };
        let (first, second) = (run_seed(seed, config()), run_seed(seed, config()));
        match first_difference(&first.trace(), &second.trace()) {
            Some(difference) => differed.push(format!("raft seed {seed}: {difference}")),
            None => println!(
                "raft seed {seed}: the same twice, trace {:016x}, {} events",
                first.trace_hash(),
                first.trace().len()
            ),
        }
        assert_eq!(
            first.trace_hash() == second.trace_hash(),
            first.trace() == second.trace()
        );
    }
    assert!(
        differed.is_empty(),
        "{} of {count} raft seeds ran differently the second time:\n{}",
        differed.len(),
        differed.join("\n")
    );
}

#[test]
#[ignore = "a batch of seeds; run it by name"]
fn raft_seeds() {
    let (clocks, disks, groups) = (clocks(), disks(), groups());
    let start = env("FELIX_SIM_SEED_START", 1);
    let count = env("FELIX_SIM_SEEDS", 4);
    // Every seed runs, so one batch says which seeds a change breaks.
    let failures: Vec<String> = (start..start + count)
        .filter_map(|seed| failure(seed, clocks, disks, true, groups))
        .collect();
    assert!(
        failures.is_empty(),
        "{} of {count} raft seeds failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Seed 1 with a leader change and majority relaxed cuts, on runtime seeds
/// 76 and 94. A placement hand-over opened term 6 after the final log was
/// read, and the run judged that open against the older log (#3126).
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_1_opens_after_the_final_read() {
    for runtime_seed in [76, 94] {
        let config = RaftSimConfig {
            disks: Disks::MajorityCutRelaxed,
            runtime_seed: Some(runtime_seed),
            ..RaftSimConfig::default()
        };
        if let Err(failure) = checked(1, config) {
            panic!("runtime seed {runtime_seed}: {failure}");
        }
    }
}

/// Seed `FELIX_SIM_SEED` (default 1) with majority relaxed cuts, once per
/// runtime seed: `FELIX_SIM_RUNTIME_SEEDS` of them from
/// `FELIX_SIM_RUNTIME_SEED_START`. Reaches interleavings that a seed alone
/// does not.
#[test]
#[ignore = "a search over runtime seeds; run with --cfg tokio_unstable"]
fn raft_runtime_seeds() {
    let start = env("FELIX_SIM_RUNTIME_SEED_START", 0);
    let count = env("FELIX_SIM_RUNTIME_SEEDS", 1);
    let seed = env("FELIX_SIM_SEED", 1);
    let mut failures = Vec::new();
    for runtime_seed in start..start + count {
        let config = RaftSimConfig {
            disks: Disks::MajorityCutRelaxed,
            runtime_seed: Some(runtime_seed),
            ..RaftSimConfig::default()
        };
        if let Err(failure) = checked(seed, config) {
            failures.push(format!("runtime seed {runtime_seed}: {failure}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The twin of rule 24 on a pinned seed: a deposed leader that serves polls
/// with no read index hands out records its successor's acks already passed,
/// and the no-regress rule reports it. The unit twin tries 16 seeds, since
/// without a seeded `select!` a seed reports it only some of the time; here a
/// seed replays, so one that reports it always does.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn raft_seed_1_reports_a_group_poll_with_no_read_index() {
    use felix_cluster::history::checker::Rule;
    let config = RaftSimConfig {
        groups: Some(ClaimsSetting::Leader),
        stale_group_leader: true,
        nemesis: Duration::from_secs(20),
        ..RaftSimConfig::default()
    };
    let outcome = run_seed(1, config);
    assert!(!outcome.report.has(Rule::GroupNoLoss), "{outcome}");
    assert!(
        outcome.report.has(Rule::GroupNoRegress),
        "the stale poll was not reported\n{outcome}"
    );
}

/// The group workload replays too: each seed, run twice with a group on each
/// shard in each claim setting, is the same run event for event.
#[test]
#[cfg_attr(
    not(tokio_unstable),
    ignore = "needs RUSTFLAGS=\"--cfg tokio_unstable\" for a seeded select!"
)]
fn each_raft_seed_with_consumer_groups_runs_the_same_twice() {
    let mut differed = Vec::new();
    for claims in [ClaimsSetting::Leader, ClaimsSetting::Durable] {
        for seed in 1..=16 {
            let config = || RaftSimConfig {
                groups: Some(claims),
                ..RaftSimConfig::default()
            };
            let (first, second) = (run_seed(seed, config()), run_seed(seed, config()));
            if let Some(difference) = first_difference(&first.trace(), &second.trace()) {
                differed.push(format!("{claims:?} seed {seed}: {difference}"));
            }
        }
    }
    assert!(
        differed.is_empty(),
        "{} runs differed the second time:\n{}",
        differed.len(),
        differed.join("\n")
    );
}

#[test]
fn dead_letters_do_not_stand_in_for_judged_records() {
    let covered = |judged, dead_lettered| RegressCoverage {
        records: 1000,
        chained: judged,
        judged,
        dead_lettered,
    };
    assert!(too_little_judged(covered(0, 150)).is_some());
    assert!(too_little_judged(covered(MIN_GROUP_JUDGED_ALONE, 150)).is_none());
    assert!(too_little_judged(covered(500, 0)).is_none());
}
