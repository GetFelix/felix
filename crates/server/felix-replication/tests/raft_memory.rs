//! What a Raft member adds to a shard's memory, measured against the
//! design's estimate (`docs/per-shard-raft.md`, "The groups-per-broker
//! gate"), and what an idle memory group costs
//! (`docs/memory-groups-design.md`, "Memory and tasks"). Its own test
//! binary: it counts every allocation in the process, so its tests take
//! turns ([`ONE_AT_A_TIME`]).

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use felix_replication::raft::{
    BrokerLease, GroupId, GroupRuntime, MemberId, RaftReply, RaftRequest, RaftTransport, Refused,
    Role, RuntimeConfig,
};
use felix_replication::{ShardKey, ShardKind};
use felix_storage::DiskLog;
use felix_storage::log::{AppendOnlyLog, AppendRecord, FsyncMode, LogConfig, RecordMark};
use felix_storage::raft_log::{FrameStore, FrameStoreConfig};

/// Bytes allocated and not yet freed, in allocations under [`RESERVATION`].
static LIVE: AtomicUsize = AtomicUsize::new(0);
/// The same in allocations of [`RESERVATION`] or more.
static RESERVED: AtomicUsize = AtomicUsize::new(0);
/// An allocation this large is not a member's working memory. openraft
/// builds its histogram scale tables once in a process, about 26 MiB however
/// many members there are, so they are counted apart from what the gate
/// measures.
const RESERVATION: usize = 128 * 1024;

fn counter(size: usize) -> &'static AtomicUsize {
    if size >= RESERVATION {
        &RESERVED
    } else {
        &LIVE
    }
}

/// `RAFT_MEMORY_TRACE=<bytes>`: also keep a backtrace for each live
/// allocation of at least that size, and print where a member's bytes are.
static TRACE_MIN: AtomicUsize = AtomicUsize::new(0);
static TRACED: parking_lot::Mutex<Option<HashMap<usize, (usize, std::backtrace::Backtrace)>>> =
    parking_lot::Mutex::new(None);
thread_local! {
    static TRACING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn trace(change: impl FnOnce(&mut HashMap<usize, (usize, std::backtrace::Backtrace)>)) {
    // Tracing allocates, which must not trace itself.
    let _ = TRACING.try_with(|tracing| {
        if !tracing.replace(true) {
            if let Some(traced) = TRACED.lock().as_mut() {
                change(traced);
            }
            tracing.set(false);
        }
    });
}

fn traced_alloc(ptr: *mut u8, size: usize) {
    let min = TRACE_MIN.load(Ordering::Relaxed);
    if min != 0 && size >= min && size < RESERVATION {
        trace(|traced| {
            traced.insert(
                ptr as usize,
                (size, std::backtrace::Backtrace::force_capture()),
            );
        });
    }
}

fn traced_free(ptr: *mut u8) {
    if TRACE_MIN.load(Ordering::Relaxed) != 0 {
        trace(|traced| {
            traced.remove(&(ptr as usize));
        });
    }
}

/// The live traced allocations by call site, largest first.
fn print_trace(members: usize) {
    let Some(traced) = TRACED.lock().take() else {
        return;
    };
    TRACE_MIN.store(0, Ordering::Relaxed);
    let mut sites: HashMap<String, (usize, usize, usize)> = HashMap::new();
    for (size, backtrace) in traced.into_values() {
        let text = backtrace.to_string();
        // The frames above the allocator, without addresses or line noise.
        let frames: Vec<&str> = text
            .lines()
            .filter_map(|line| line.trim().split_once(": "))
            .map(|(_, frame)| frame)
            .filter(|frame| !frame.contains("alloc") && !frame.contains("raft_memory::trace"))
            .take(14)
            .collect();
        let site = sites.entry(frames.join("\n    ")).or_default();
        site.0 += size;
        site.1 += 1;
        site.2 = site.2.max(size);
    }
    let mut sites: Vec<_> = sites.into_iter().collect();
    sites.sort_by_key(|(_, (bytes, ..))| std::cmp::Reverse(*bytes));
    for (site, (bytes, count, largest)) in sites.into_iter().take(25) {
        println!(
            "{} B a member in {count} allocations, the largest {largest} B:\n    {site}",
            bytes / members
        );
    }
}

struct Counting;

// SAFETY: every call goes to `System` unchanged; this only counts.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        counter(layout.size()).fetch_add(layout.size(), Ordering::Relaxed);
        let ptr = unsafe { System.alloc(layout) };
        traced_alloc(ptr, layout.size());
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        counter(layout.size()).fetch_sub(layout.size(), Ordering::Relaxed);
        traced_free(ptr);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        counter(new_size).fetch_add(new_size, Ordering::Relaxed);
        counter(layout.size()).fetch_sub(layout.size(), Ordering::Relaxed);
        traced_free(ptr);
        let ptr = unsafe { System.realloc(ptr, layout, new_size) };
        traced_alloc(ptr, new_size);
        ptr
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const BROKERS: [&str; 3] = ["a", "b", "c"];
const GROUPS: u32 = 40;
/// A drift alarm, not the memory bound: the release gate's row 10 (250 MB over
/// v0.7 at 1,500 members a broker) is that. Linux CI measures about 87 KB a member
/// here in a debug build (120 members), so this is that plus 10%. A member at the
/// budget is 2,600 members in 250 MB of heap, before the process's own base. If it
/// fails, the cost per member grew, and the design has to hear about it. See
/// "The groups-per-broker gate" in the design.
const MEMBER_BUDGET: usize = 96 * 1024;
/// What the process may hold in allocations of [`RESERVATION`] or more:
/// none at the pinned rev (25 MiB of histograms on 0.10.1). One such buffer
/// in every member would add at least 15 MB, as the 8,192-slot responder
/// queue once did (openraft#2323).
const PROCESS_RESERVE: usize = 8 * 1024 * 1024;

/// What an idle memory group may cost, the group and its empty log
/// together. The design asked for 32 KiB. This measures about 72 KB at the
/// pinned openraft, nearly all of it openraft's own: its four channels'
/// first blocks and the six tasks every node spawns, none of which its
/// config turns off. That cost is accepted ("Decisions" in the design), and
/// the bound keeps it from growing.
const MEMORY_GROUP_BUDGET: usize = 80 * 1024;
/// How many memory groups the budget test opens.
const MEMORY_GROUPS: usize = 200;

/// The tests read the process's allocation counters, so they cannot overlap.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default)]
struct Net {
    brokers: parking_lot::Mutex<HashMap<String, GroupRuntime>>,
}

#[async_trait]
impl RaftTransport for Net {
    async fn send(&self, request: RaftRequest) -> Result<RaftReply, Refused> {
        let runtime = self.brokers.lock().get(&*request.to().broker).cloned();
        match runtime {
            Some(runtime) => runtime.handle_unchecked(request).await,
            None => Err(Refused::Unreachable("no such broker".into())),
        }
    }
}

fn shard(n: u32) -> ShardKey {
    ShardKey {
        tenant_id: "t".into(),
        namespace: "ns".into(),
        stream: "orders".into(),
        shard: n,
        kind: ShardKind::Stream,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_member_stays_within_the_designs_memory() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let root = tempfile::tempdir().expect("dir");
    let net = Arc::new(Net::default());
    for broker in BROKERS {
        let transport: Arc<dyn RaftTransport> = net.clone();
        let runtime =
            GroupRuntime::start(broker, RuntimeConfig::default(), transport).expect("timers");
        net.brokers.lock().insert(broker.into(), runtime);
    }
    let runtime = |broker: &str| net.brokers.lock()[broker].clone();

    // The logs first: a shard has one with or without Raft, so it is not
    // part of what Raft adds.
    let config = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        raft_log: true,
        ..LogConfig::default()
    };
    let mut logs = Vec::new();
    for broker in BROKERS {
        for n in 0..GROUPS {
            let dir = root.path().join(broker).join(n.to_string());
            std::fs::create_dir_all(&dir).expect("dir");
            let log = FrameStore::open(
                &dir,
                &format!("t/ns/orders/{n}"),
                FrameStoreConfig::from(&config),
            )
            .expect("log");
            logs.push((broker, n, log));
        }
    }
    // What a log allocates once it is written to, with or without Raft:
    // measured on plain logs that take two records each, as a new member's
    // log does, and taken off below.
    let plain = LogConfig {
        raft_log: false,
        ..config.clone()
    };
    let mut written = Vec::new();
    for n in 0..GROUPS {
        let dir = root.path().join("plain").join(n.to_string());
        std::fs::create_dir_all(&dir).expect("dir");
        written.push(DiskLog::open(dir, format!("t/ns/plain/{n}"), plain.clone()).expect("log"));
    }
    let unwritten = LIVE.load(Ordering::Relaxed);
    for log in &written {
        for _ in 0..2 {
            let record = AppendRecord {
                payload: Bytes::from_static(b"record"),
                timestamp_micros: 1_700_000_000,
                mark: RecordMark::None,
                publisher: None,
                headers: None,
            };
            log.append(&[record]).await.expect("append");
        }
    }
    let a_written_log = (LIVE.load(Ordering::Relaxed) - unwritten) / written.len();

    if let Some(min) = std::env::var("RAFT_MEMORY_TRACE")
        .ok()
        .and_then(|min| min.parse().ok())
    {
        *TRACED.lock() = Some(HashMap::new());
        TRACE_MIN.store(min, Ordering::Relaxed);
    }
    let before = LIVE.load(Ordering::Relaxed);
    let reserved_before = RESERVED.load(Ordering::Relaxed);

    let members: BTreeSet<_> = BROKERS.iter().map(|b| MemberId::new(*b, 1)).collect();
    for (broker, n, log) in &logs {
        let group = GroupId::new(shard(*n), 0);
        runtime(broker)
            .open(group, 1, log.clone())
            .await
            .expect("open");
    }

    // Led, with every member following that leader and holding its first
    // entry.
    let statuses = |n: u32| -> Vec<_> {
        BROKERS
            .iter()
            .filter_map(|broker| runtime(broker).status(&shard(n)))
            .collect()
    };
    let settled = |n: u32| {
        let statuses = statuses(n);
        let leader = statuses.iter().find(|status| status.role == Role::Leader);
        leader.is_some_and(|leader| {
            statuses.iter().all(|status| {
                status.leader.as_ref() == Some(&leader.member)
                    && status.committed == leader.last_index
            })
        })
    };
    // One group at a time, each led by the member told first, so leaders
    // spread over the brokers and no group waits out a split vote. Forming
    // them all at once is a storm of vote fsyncs, which is not what this
    // measures.
    for n in 0..GROUPS {
        let first = BROKERS[n as usize % BROKERS.len()];
        runtime(first)
            .initialize(&shard(n), members.clone())
            .await
            .expect("initialize");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
        while !settled(n) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "group {n} did not settle: {:#?}",
                statuses(n)
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let leading = |broker: &str| {
        (0..GROUPS)
            .filter(|n| {
                runtime(broker).status(&shard(*n)).map(|status| status.role) == Some(Role::Leader)
            })
            .count()
    };
    let leaders: Vec<_> = BROKERS.iter().map(|broker| leading(broker)).collect();
    // A few heartbeats of doing nothing.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after = LIVE.load(Ordering::Relaxed);

    let members = BROKERS.len() * GROUPS as usize;
    let with_log = after.saturating_sub(before) / members;
    let each = with_log.saturating_sub(a_written_log);
    let reserved = RESERVED
        .load(Ordering::Relaxed)
        .saturating_sub(reserved_before);
    // Written to stderr directly: `println!` is swallowed when the test passes, and the
    // figure is what the budget is set from.
    {
        use std::io::Write;
        let _ = writeln!(
            std::io::stderr(),
            "raft_memory: {members} idle members, leaders per broker {leaders:?}: {} KB each \
             ({each} bytes), after {} KB for a written log, and {} MiB in large allocations \
             for the whole process that are not counted",
            each / 1024,
            a_written_log / 1024,
            reserved / (1024 * 1024)
        );
    }
    print_trace(members);
    // The budget is set from Linux CI. The macOS allocator and thread stacks give other
    // sizes, so there the figure is printed and not asserted.
    assert!(
        cfg!(not(target_os = "linux")) || each <= MEMBER_BUDGET,
        "a member costs {each} bytes, over the {MEMBER_BUDGET} budget"
    );

    assert!(
        reserved <= PROCESS_RESERVE,
        "{reserved} bytes in large allocations: a member is reserving a large buffer again"
    );

    for broker in BROKERS {
        runtime(broker).shutdown().await;
    }
}

struct Holding;

impl BrokerLease for Holding {
    fn holds(&self) -> bool {
        true
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_memory_group_stays_within_its_budget() {
    let _turn = ONE_AT_A_TIME.lock().await;
    let runtime = GroupRuntime::start("a", RuntimeConfig::default(), Arc::new(Net::default()))
        .expect("timers");
    let lease: Arc<dyn BrokerLease> = Arc::new(Holding);
    let keep = NonZeroUsize::new(1024).expect("nonzero");
    // One first, so what openraft builds once a process is not counted.
    runtime
        .open_memory(GroupId::new(shard(0), 0), 1, keep, Arc::clone(&lease))
        .await
        .expect("open");
    tokio::time::sleep(Duration::from_millis(200)).await;

    if let Some(min) = std::env::var("RAFT_MEMORY_TRACE")
        .ok()
        .and_then(|min| min.parse().ok())
    {
        *TRACED.lock() = Some(HashMap::new());
        TRACE_MIN.store(min, Ordering::Relaxed);
    }
    let before = LIVE.load(Ordering::Relaxed);
    let reserved_before = RESERVED.load(Ordering::Relaxed);
    for n in 1..=MEMORY_GROUPS as u32 {
        runtime
            .open_memory(GroupId::new(shard(n), 0), 1, keep, Arc::clone(&lease))
            .await
            .expect("open");
    }
    // Idle for a while: nothing should tick, beat or snapshot.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after = LIVE.load(Ordering::Relaxed);
    let reserved = RESERVED
        .load(Ordering::Relaxed)
        .saturating_sub(reserved_before);
    let each = after.saturating_sub(before) / MEMORY_GROUPS;
    println!(
        "{MEMORY_GROUPS} idle memory groups: {each} bytes each, and {reserved} bytes in large \
         allocations that are not counted"
    );
    print_trace(MEMORY_GROUPS);
    assert!(
        each <= MEMORY_GROUP_BUDGET,
        "an idle memory group costs {each} bytes, over the {MEMORY_GROUP_BUDGET} budget"
    );
    assert!(
        reserved <= PROCESS_RESERVE,
        "{reserved} bytes in large allocations: a memory group reserves a large buffer"
    );
    runtime.shutdown().await;
}
