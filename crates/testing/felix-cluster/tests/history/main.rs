//! A fault campaign against a real three-broker cluster, checked afterwards
//! with the list-append history checker.
//!
//! Short and seeded by default, so it runs on every PR and a failure replays
//! the same fault schedule. The nightly workflow runs it for longer with a
//! random seed and every fault family. See `docs/history-checker.md`.
//!
//! The adversarial campaign runs on four brokers.
//! `FELIX_HISTORY_NEMESIS=election` runs the main campaign with only leader
//! kills while the control plane is down.
//!
//! ```text
//! FELIX_HISTORY_SEED=1234 FELIX_HISTORY_DURATION_SECS=300 FELIX_HISTORY_NEMESIS=adversarial \
//!     cargo test -p felix-cluster --test history -- --nocapture
//! ```
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use felix_cluster::history::model::{Action, AppendOutcome};
use felix_cluster::history::nemesis::ClusterView;
use felix_cluster::history::register::RegisterAction;
use felix_cluster::history::rng::Rng;
use felix_cluster::history::{
    self, Campaign, EveryFamily, Fault, FaultFamily, FaultKind, History, Nemesis, RandomNemesis,
};
use serial_test::serial;

/// The per-PR seed. Any seed should pass; a fixed one keeps a red run
/// reproducible.
const SEED: u64 = 0x5eed_0001;

/// Long enough for several faults of each kind, short enough for the PR job.
const DURATION: Duration = Duration::from_secs(45);

/// Long enough for [`every_family`] to go once round the families, faults
/// that restart a broker included. A kind refused on the way is picked again,
/// and the campaign runs on, up to twice this, until every family has healed.
const EVERY_FAMILY_DURATION: Duration = Duration::from_secs(75);

/// Long enough for [`RoundRobin`] to go once round the adversarial kinds,
/// each followed by the wait for every shard to serve again.
const ADVERSARIAL_DURATION: Duration = Duration::from_secs(150);

/// **Acknowledged `Quorum` appends survive kills, pauses and partitions**,
/// nothing is duplicated or reordered, reads are prefixes of the final log,
/// no read sees a value that was never written or was refused, and no
/// `Quorum` cache get is stale.
///
/// A run given `FELIX_HISTORY_DURATION_SECS`, as the nightly one is, also
/// cuts links, skews clocks, fails fsyncs, moves shards and drains brokers
/// ([`RandomNemesis::all_faults`]), or with `FELIX_HISTORY_NEMESIS=adversarial`
/// injects the compound faults on four brokers
/// ([`RandomNemesis::adversarial`]).
/// The per-PR run keeps [`RandomNemesis::process_faults`], so its fixed seed
/// replays the schedule it always has.
///
/// After every heal each shard must serve again within a bound, or the run
/// fails naming the shards that are stuck.
#[serial]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fault_campaign_keeps_quorum_histories_valid() {
    let mut campaign = Campaign::from_env(SEED, DURATION).expect("campaign settings");
    let long = std::env::var_os(history::campaign::DURATION_VAR).is_some();
    let nemesis_var = std::env::var(history::campaign::NEMESIS_VAR).ok();
    let (mut nemesis, faults) = match nemesis_var.as_deref() {
        Some("adversarial") => {
            campaign = campaign.with_spare_broker();
            (RandomNemesis::adversarial(), "adversarial faults")
        }
        Some("metadata") => (
            RandomNemesis::metadata(),
            "faults on a three-member metadata group",
        ),
        Some("election") => (
            RandomNemesis::election(),
            "leader kills with the control plane down",
        ),
        Some("all") | None if long => (RandomNemesis::all_faults(), "every fault family"),
        None => (RandomNemesis::process_faults(), "process faults"),
        Some(other) => panic!(
            "{}={other:?} is not `all`, `adversarial`, `election` or `metadata`",
            history::campaign::NEMESIS_VAR
        ),
    };
    let seed = campaign.seed;
    println!(
        "history campaign: seed {seed}, {:?}, {faults}; rerun with \
         FELIX_HISTORY_SEED={seed}",
        campaign.duration
    );
    let history = run_checked(&campaign, &mut nemesis).await;
    assert!(
        history.faults.iter().any(|f| f.what.starts_with("healed")),
        "seed {seed}: no fault was injected and healed"
    );
}

/// **Every fault family runs through the campaign and heals.** Link, clock,
/// disk and assignment faults, one after another with the process faults,
/// leave a
/// valid history, and at least one fault of each family is injected and
/// healed. What the long random schedule relies on, checked on every PR.
#[serial]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_fault_family_is_injected_and_healed_in_a_campaign() {
    let mut campaign = Campaign::from_env(SEED, EVERY_FAMILY_DURATION).expect("campaign settings");
    // Fixed: the nightly's long random run already covers these faults.
    campaign.duration = EVERY_FAMILY_DURATION;
    let seed = campaign.seed;
    println!(
        "every-family campaign: seed {seed}; rerun with \
         FELIX_HISTORY_SEED={seed}"
    );
    let mut nemesis = every_family();
    let history = run_checked(&campaign, &mut nemesis).await;

    let healed: BTreeSet<FaultFamily> = nemesis
        .picked
        .iter()
        .filter(|fault| {
            let line = format!("healed {fault}");
            history.faults.iter().any(|f| f.what == line)
        })
        .map(Fault::family)
        .collect();
    for family in [
        FaultFamily::Process,
        FaultFamily::Link,
        FaultFamily::Clock,
        FaultFamily::Disk,
        FaultFamily::Assignment,
    ] {
        assert!(
            healed.contains(&family),
            "seed {seed}: no {family:?} fault was injected and healed; picked {:?}; refused: {:?}",
            nemesis.picked,
            history
                .faults
                .iter()
                .filter(|f| f.what.starts_with("could not"))
                .map(|f| &f.what)
                .collect::<Vec<_>>(),
        );
    }
}

/// **The adversarial faults run through the campaign, and the cluster
/// recovers from each.** Two brokers killed at once, a leader isolated
/// until it fails over, a partition beside a delayed link, two random faults
/// together, a move cut short by a kill, a restart loop, a torn write, a
/// drain that replaces follower copies, a power loss on every broker (Linux
/// only; elsewhere it is logged as not injected) and a control plane crash
/// with work in flight, one after another on four brokers
/// with the clients writing throughout. The history stays valid, and after
/// each heal every shard serves again within the liveness bound.
#[serial]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adversarial_faults_heal_and_every_shard_serves_again() {
    let mut campaign = Campaign::from_env(SEED, ADVERSARIAL_DURATION)
        .expect("campaign settings")
        .with_spare_broker();
    campaign.duration = ADVERSARIAL_DURATION;
    let seed = campaign.seed;
    println!(
        "adversarial campaign: seed {seed}; rerun with \
         FELIX_HISTORY_SEED={seed}"
    );
    let mut nemesis = RoundRobin::new(adversarial_order());
    let history = run_checked(&campaign, &mut nemesis).await;

    let healed: BTreeSet<String> = nemesis
        .picked
        .iter()
        .filter(|fault| {
            let line = format!("healed {fault}");
            history.faults.iter().any(|f| f.what == line)
        })
        .map(|fault| format!("{:?}", fault.kind()))
        .collect();
    // An isolation that forced no failover is logged as one that could not
    // be injected, so a healed one is a partition that caused a failover.
    for kind in ASSERTED_ADVERSARIAL_KINDS {
        assert!(
            healed.contains(&format!("{kind:?}")),
            "seed {seed}: no {kind:?} was injected and healed; picked {:?}",
            nemesis.picked,
        );
    }
}

/// The adversarial kinds the test requires to have been injected and healed.
const ASSERTED_ADVERSARIAL_KINDS: [FaultKind; 3] = [
    FaultKind::Isolate,
    FaultKind::KillTwo,
    FaultKind::RestartLoop,
];

/// The adversarial kinds with [`ASSERTED_ADVERSARIAL_KINDS`] first. The
/// seed only varies timings and targets, so a slow run that fits fewer
/// faults into the duration would otherwise stop before a kind listed late
/// and fail the coverage check for a reason that is not a Felix bug. Going
/// first makes that much less likely, not impossible.
fn adversarial_order() -> Vec<FaultKind> {
    let listed = RandomNemesis::adversarial();
    let rest = listed
        .kinds()
        .iter()
        .filter(|kind| !ASSERTED_ADVERSARIAL_KINDS.contains(kind))
        .copied();
    ASSERTED_ADVERSARIAL_KINDS.into_iter().chain(rest).collect()
}

/// Long enough for [`RoundRobin`] to go round a power loss and a control
/// plane crash at least once each.
const OUTAGE_DURATION: Duration = Duration::from_secs(60);

/// **Nothing acknowledged is lost when every broker loses power at once, or
/// when the control plane crashes with work in flight.** A power loss keeps
/// only what each broker flushed, so an acknowledged append or cache put
/// missing afterwards is a write acknowledged before it was durable. The
/// power loss needs Linux; elsewhere it is logged as not injected and only
/// the control plane crash is checked.
#[serial]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_power_loss_or_a_control_plane_crash_loses_nothing_acknowledged() {
    let mut campaign = Campaign::from_env(SEED, OUTAGE_DURATION).expect("campaign settings");
    campaign.duration = OUTAGE_DURATION;
    let seed = campaign.seed;
    println!(
        "outage campaign: seed {seed}; rerun with \
         FELIX_HISTORY_SEED={seed}"
    );
    let mut nemesis = RoundRobin::new(vec![FaultKind::PowerLoss, FaultKind::ControlPlaneCrash]);
    let history = run_checked(&campaign, &mut nemesis).await;

    let healed: BTreeSet<String> = nemesis
        .picked
        .iter()
        .filter(|fault| {
            let line = format!("healed {fault}");
            history.faults.iter().any(|f| f.what == line)
        })
        .map(|fault| format!("{:?}", fault.kind()))
        .collect();
    let mut expected = vec![FaultKind::ControlPlaneCrash];
    if cfg!(target_os = "linux") {
        expected.push(FaultKind::PowerLoss);
    }
    for kind in expected {
        assert!(
            healed.contains(&format!("{kind:?}")),
            "seed {seed}: no {kind:?} was injected and healed; picked {:?}",
            nemesis.picked,
        );
    }
}

/// Long enough for two or three rounds of a leader kill with the control plane
/// down: the election, the hold, the control plane's return and the recovery
/// check after it.
const ELECTION_DURATION: Duration = Duration::from_secs(90);

/// **Replicas elect a leader while the control plane is down, and the history
/// stays valid.** With `replica_election` finalized, each fault crashes the
/// control plane, then kills a leader while the clients and subscribers keep
/// going. Within a bound, with the control plane still down, some other broker
/// opens each of the killed leader's shards at a later generation and takes a
/// probe. Half the time the killed broker is started again before the control
/// plane returns; nothing waits for it to rejoin then. Afterwards no
/// acknowledged write is lost, delivery is in order, and no two brokers
/// opened one shard at the same generation (rule 21, from the broker logs).
#[serial]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_elect_a_leader_while_the_control_plane_is_down() {
    let mut campaign = Campaign::from_env(SEED, ELECTION_DURATION).expect("campaign settings");
    campaign.duration = ELECTION_DURATION;
    let seed = campaign.seed;
    println!(
        "election campaign: seed {seed}; rerun with \
         FELIX_HISTORY_SEED={seed}"
    );
    let mut nemesis = RoundRobin::new(vec![FaultKind::ElectWithoutControlPlane]);
    let history = run_checked(&campaign, &mut nemesis).await;

    // Counted from the timeline rather than from `picked`: two faults can
    // print the same, and a skipped one is still picked.
    let count = |prefix: &str| {
        history
            .faults
            .iter()
            .filter(|f| f.what.starts_with(prefix))
            .count()
    };
    let healed = count("healed crash the control plane and kill leader");
    let skipped = count("could not crash the control plane and kill leader");
    assert!(
        healed >= 1,
        "seed {seed}: no leader was killed with the control plane down and healed \
         ({skipped} skipped); picked {:?}",
        nemesis.picked,
    );
    // Each line is an open at a later generation by a broker other than the
    // killed leader, read from its log and then probed.
    let elected = history
        .faults
        .iter()
        .filter(|f| f.what.contains("with the control plane down"))
        .count();
    assert!(
        elected >= healed,
        "seed {seed}: {healed} kill(s) healed but only {elected} election(s) seen"
    );
    assert!(
        !history.opens.is_empty(),
        "seed {seed}: no open was read from the broker logs, so rule 21 checked nothing"
    );
    println!("{healed} election fault(s) healed, {skipped} skipped, {elected} shard(s) elected");
}

/// Long enough for [`CacheLeader`] to fault the cache's leader several times.
const CACHE_PROMOTION_DURATION: Duration = Duration::from_secs(60);

/// **`Quorum` cache puts survive promotions of the cache shard.** Every fault
/// lands on whichever broker leads the cache, a pause, a kill or a partition
/// in turn, so its shard is promoted while the clients write to it, with
/// every lease-free feature finalized, `fenced_caches` included: a promoted
/// cache shard fences a majority before it serves, and puts are acknowledged
/// by the followers. The history stays valid, no acknowledged put is lost and
/// no get is stale, and the cache changes leader at least once.
#[serial]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_cache_writes_survive_a_promotion_in_a_campaign() {
    let mut campaign =
        Campaign::from_env(SEED, CACHE_PROMOTION_DURATION).expect("campaign settings");
    campaign.duration = CACHE_PROMOTION_DURATION;
    let seed = campaign.seed;
    println!(
        "cache promotion campaign: seed {seed}; rerun with \
         FELIX_HISTORY_SEED={seed}"
    );
    let mut nemesis = CacheLeader::default();
    run_checked(&campaign, &mut nemesis).await;
    assert!(
        nemesis.leaders.len() >= 2,
        "seed {seed}: the cache was never promoted; it was only led by {:?}",
        nemesis.leaders,
    );
}

/// Long enough for [`ReuseOffsets`] to go once round its four faults, each
/// with its recovery and the reads from every broker after it.
const OFFSET_REUSE_DURATION: Duration = Duration::from_secs(120);

/// The `Leader` list the offset-reuse campaign adds.
const LEADER_LIST: &str = "history-leader";

/// **No offset of a stream is ever held as two records**, on Raft. A
/// `Leader` list joins the three `Quorum` ones, two subscribers follow each
/// list, and every list is read from every broker after each recovery. The
/// faults land on whichever broker leads the `Leader` list while the clients
/// write to it: a kill and restart, a partition that deposes it, a machine
/// crash that leaves its unsynced tail untrusted, and its storage wiped.
/// Rule 22 then holds every acknowledgement, read and delivery of an offset
/// against every other.
#[serial]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_offset_is_held_as_two_records_across_leader_faults() {
    let mut campaign = Campaign::from_env(SEED, OFFSET_REUSE_DURATION)
        .expect("campaign settings")
        .with_leader_list(LEADER_LIST);
    campaign.duration = OFFSET_REUSE_DURATION;
    let seed = campaign.seed;
    println!("offset-reuse campaign: seed {seed}; rerun with FELIX_HISTORY_SEED={seed}");
    let mut nemesis = ReuseOffsets::default();
    let history = run_checked(&campaign, &mut nemesis).await;

    for kind in ReuseOffsets::ORDER {
        assert!(
            nemesis.healed.contains(&format!("{kind:?}")),
            "seed {seed}: no {kind:?} on the `Leader` list's leader was injected and healed;              healed {:?}",
            nemesis.healed
        );
    }
    // A rule with nothing to compare proves nothing.
    let delivered: Vec<usize> = history
        .subscriptions
        .iter()
        .filter(|s| s.list == LEADER_LIST)
        .map(|s| s.delivered.len())
        .collect();
    assert!(
        delivered.len() == 2 && delivered.iter().all(|n| *n >= 20),
        "seed {seed}: the `Leader` list's subscribers were delivered {delivered:?}"
    );
    let reads = history
        .ops
        .iter()
        .filter(|op| {
            op.process == campaign.clients + 1
                && matches!(&op.action, Action::Read { list, observed }
                    if list == LEADER_LIST && !observed.is_empty())
        })
        .count();
    assert!(
        reads >= campaign.nodes * ReuseOffsets::ORDER.len(),
        "seed {seed}: only {reads} reads of the `Leader` list from every broker saw anything"
    );
}

const GROUP_DURATION: Duration = Duration::from_secs(60);

/// **A consumer group loses nothing and hands no record to two holders at
/// once**, with claims held in the leader's memory. Two clients per list poll,
/// ack, nack and extend while brokers are killed, paused and partitioned,
/// and the group is drained after the heal. Rules 23 to 26 judge it: no
/// acknowledged append goes undelivered, no record comes back after its ack,
/// and no record is held twice in one term.
#[serial]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_held_group_claims_stay_single_holder_across_faults() {
    group_campaign(felix_wire::GroupClaims::Leader).await;
}

/// The same with `durable` claims, which also hold across a change of leader:
/// rule 26 allows no overlapping claims on a record in any terms.
#[serial]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_group_claims_stay_single_holder_across_faults() {
    group_campaign(felix_wire::GroupClaims::Durable).await;
}

async fn group_campaign(claims: felix_wire::GroupClaims) {
    let mut campaign = Campaign::from_env(SEED, GROUP_DURATION)
        .expect("campaign settings")
        .with_groups(claims);
    campaign.duration = GROUP_DURATION;
    let seed = campaign.seed;
    println!("group campaign ({claims:?}): seed {seed}; rerun with FELIX_HISTORY_SEED={seed}");
    let mut nemesis = RandomNemesis::process_faults();
    let history = run_checked(&campaign, &mut nemesis).await;

    // Rules with nothing to compare prove nothing.
    let delivered: usize = history
        .groups
        .ops
        .iter()
        .map(|op| op.delivered().len())
        .sum();
    let termed = history
        .groups
        .ops
        .iter()
        .flat_map(|op| op.delivered())
        .filter(|delivery| delivery.term.is_some())
        .count();
    assert!(
        delivered >= 100,
        "seed {seed}: the groups were handed only {delivered} records"
    );
    assert_eq!(
        termed, delivered,
        "seed {seed}: some deliveries named no term"
    );
    assert_eq!(
        history.groups.drained.len(),
        campaign.lists.len(),
        "seed {seed}: not every group drained"
    );
    assert_eq!(history.groups.claims.len(), campaign.lists.len());
}

/// Faults whoever leads [`LEADER_LIST`], going round [`Self::ORDER`], and
/// remembers which kinds were healed.
#[derive(Default)]
struct ReuseOffsets {
    next: usize,
    healed: BTreeSet<String>,
}

impl ReuseOffsets {
    const ORDER: [FaultKind; 4] = [
        FaultKind::Kill,
        FaultKind::Partition,
        FaultKind::MachineCrash,
        FaultKind::Wipe,
    ];
}

impl Nemesis for ReuseOffsets {
    fn next_fault(&mut self, _rng: &mut Rng, view: &ClusterView) -> Option<Fault> {
        let node = view
            .shards
            .iter()
            .find(|shard| shard.kind == "stream" && shard.name == LEADER_LIST)?
            .leader
            .clone();
        let fault = match Self::ORDER[self.next % Self::ORDER.len()] {
            FaultKind::Kill => Fault::Kill { node },
            FaultKind::Partition => Fault::Partition { node },
            FaultKind::MachineCrash => Fault::MachineCrash { node },
            _ => Fault::Wipe { node },
        };
        self.next += 1;
        Some(fault)
    }

    fn outcome(&mut self, fault: &Fault, healed: bool) {
        if healed {
            self.healed.insert(format!("{:?}", fault.kind()));
        }
    }

    fn satisfied(&self) -> bool {
        self.healed.len() == Self::ORDER.len()
    }
}

/// Start a cluster for `nemesis`, run `campaign`, and check the history,
/// failing on any violation and on a campaign too quiet to prove anything.
async fn run_checked(campaign: &Campaign, nemesis: &mut impl Nemesis) -> History {
    let seed = campaign.seed;
    let started = Instant::now();
    let mut cluster = campaign
        .start(&*nemesis)
        .await
        .unwrap_or_else(|err| panic!("seed {seed}: start the cluster: {err:#}"));
    let history = campaign
        .run(&mut cluster, nemesis)
        .await
        .unwrap_or_else(|err| panic!("seed {seed}: the campaign could not finish: {err:#}"));
    println!("{}", history.summary());

    let report = history::check(&history);
    println!("{report}");
    println!("campaign took {:?}", started.elapsed());
    if !report.is_valid() {
        println!("{}", campaign.state_dump(&cluster).await);
    }
    assert!(
        report.is_valid(),
        "seed {seed}: the history broke the rules; rerun with FELIX_HISTORY_SEED={seed}\n{report}"
    );

    // A campaign where nothing happened proves nothing, however valid.
    assert!(
        history.acknowledged() >= 50,
        "seed {seed}: only {} appends were acknowledged",
        history.acknowledged()
    );
    let (puts, gets) = history
        .registers
        .iter()
        .fold((0, 0), |(puts, gets), op| match op.action {
            RegisterAction::Put {
                acknowledged: true, ..
            } => (puts + 1, gets),
            RegisterAction::Put { .. }
            | RegisterAction::Delete { .. }
            | RegisterAction::PutIf { .. } => (puts, gets),
            RegisterAction::Get { .. } => (puts, gets + 1),
        });
    if puts < 10 || gets < 10 {
        println!("cache timeline:\n{}", history.cache_timeline());
    }
    assert!(
        puts >= 10 && gets >= 10,
        "seed {seed}: only {puts} cache puts were acknowledged and {gets} gets answered"
    );
    // The rule that an append sits where its acknowledgement said can only
    // fire for appends acknowledged with an offset. Every acknowledgement
    // sent after the write carries one, so most of them should.
    let at_known_offsets = history
        .ops
        .iter()
        .filter(|op| {
            matches!(
                op.action,
                Action::Append {
                    outcome: AppendOutcome::Ok { offset: Some(_) },
                    ..
                }
            )
        })
        .count();
    assert!(
        at_known_offsets >= 40 && at_known_offsets * 2 >= history.acknowledged(),
        "seed {seed}: only {at_known_offsets} appends were acknowledged with an offset"
    );
    cluster.shutdown().await;
    history
}

/// Goes round the single fault kinds in a fixed order that visits every
/// family in its first five picks, so a short run is sure to see each one.
fn every_family() -> EveryFamily {
    EveryFamily::new(vec![
        FaultKind::DropOutbound,
        FaultKind::ClockRate,
        FaultKind::FsyncFailOnce,
        FaultKind::MoveShard,
        FaultKind::Kill,
        FaultKind::Drain,
        FaultKind::DelayOutbound,
        FaultKind::ControlPlaneClockStep,
        FaultKind::SlowFsync,
        FaultKind::Pause,
        FaultKind::DropControlPlaneReplies,
        FaultKind::Partition,
    ])
}

/// Goes round `kinds` in order, one fault of each, drawing targets from the
/// seed.
struct RoundRobin {
    kinds: Vec<RandomNemesis>,
    next: usize,
    picked: Vec<Fault>,
}

impl RoundRobin {
    fn new(order: Vec<FaultKind>) -> Self {
        Self {
            kinds: order
                .into_iter()
                .map(|kind| RandomNemesis::new(vec![kind]))
                .collect(),
            next: 0,
            picked: Vec::new(),
        }
    }
}

impl Nemesis for RoundRobin {
    fn next_fault(&mut self, rng: &mut Rng, view: &ClusterView) -> Option<Fault> {
        let slot = self.next % self.kinds.len();
        let fault = self.kinds[slot].next_fault(rng, view)?;
        self.next += 1;
        self.picked.push(fault.clone());
        Some(fault)
    }

    fn needs_proxy_links(&self) -> bool {
        self.kinds.iter().any(Nemesis::needs_proxy_links)
    }

    fn needs_fsync_on_commit(&self) -> bool {
        self.kinds.iter().any(Nemesis::needs_fsync_on_commit)
    }

    fn needs_power_loss(&self) -> bool {
        self.kinds.iter().any(Nemesis::needs_power_loss)
    }

    fn needs_election(&self) -> bool {
        self.kinds.iter().any(Nemesis::needs_election)
    }
}

/// Faults whoever leads the workload's cache, going round a pause, a kill
/// and a partition, and remembers every broker it saw leading it.
#[derive(Default)]
struct CacheLeader {
    next: usize,
    leaders: BTreeSet<String>,
}

impl Nemesis for CacheLeader {
    fn next_fault(&mut self, _rng: &mut Rng, view: &ClusterView) -> Option<Fault> {
        let node = view
            .shards
            .iter()
            .find(|shard| shard.kind == "cache")?
            .leader
            .clone();
        self.leaders.insert(node.clone());
        let fault = match self.next % 3 {
            0 => Fault::Pause { node },
            1 => Fault::Kill { node },
            _ => Fault::Partition { node },
        };
        self.next += 1;
        Some(fault)
    }
}

#[test]
fn adversarial_order_reaches_every_asserted_kind_first() {
    let order = adversarial_order();
    let mut head = order[..ASSERTED_ADVERSARIAL_KINDS.len()].to_vec();
    head.sort_by_key(|kind| format!("{kind:?}"));
    let mut asserted = ASSERTED_ADVERSARIAL_KINDS.to_vec();
    asserted.sort_by_key(|kind| format!("{kind:?}"));
    assert_eq!(head, asserted, "asserted kinds must be picked first");

    let mut all: Vec<_> = order.iter().map(|kind| format!("{kind:?}")).collect();
    all.sort();
    let mut listed: Vec<_> = RandomNemesis::adversarial()
        .kinds()
        .iter()
        .map(|kind| format!("{kind:?}"))
        .collect();
    listed.sort();
    assert_eq!(
        all, listed,
        "no adversarial kind may be dropped or repeated"
    );
}
