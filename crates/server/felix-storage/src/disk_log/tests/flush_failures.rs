//! A failed flush at every flush site of a log, on the simulator's
//! filesystem.
//!
//! Each operation is run again and again, failing its first flush, then its
//! second, and so on until it runs with none failing. A flush here is any
//! `fsync`, `fdatasync` or directory sync. After each failure the log must be
//! poisoned and refuse the next append with [`StorageError::Poisoned`], the
//! power is cut, and the reopened log must hold every record that was
//! acknowledged.
//!
//! Built only with the `sim` feature; CI runs it in the coverage job
//! (`--all-features`).

use std::future::Future;
use std::path::PathBuf;

use super::*;
use crate::sim_fs;

const KEY: &str = "t/ns/s/0";
/// Records acknowledged before the operation under test.
const BEFORE: u64 = 6;

fn config() -> LogConfig {
    LogConfig {
        // Small, so a handful of appends rolls the segment.
        segment_size_bytes: 4096,
        index_spacing_bytes: 512,
        fsync_mode: FsyncMode::OnCommit,
        rollover_threshold_percent: 100,
        max_overshoot_percent: 200,
        // Retention runs only when a test asks.
        retention_check_interval: std::time::Duration::from_secs(3600),
        ..LogConfig::default()
    }
}

fn payload(offset: Offset) -> Vec<u8> {
    format!("{offset}:{}", "x".repeat(700)).into_bytes()
}

fn numbered(offset: Offset) -> AppendRecord {
    AppendRecord {
        payload: Bytes::from(payload(offset)),
        timestamp_micros: 1_700_000_000 + offset,
        mark: Default::default(),
        publisher: None,
        headers: None,
    }
}

struct Sim(PathBuf);

impl Sim {
    fn new(name: &str, skip: u64) -> Self {
        let root = std::env::temp_dir().join(format!(
            "felix-simfs-flushfail-{}-{name}-{skip}",
            std::process::id()
        ));
        sim_fs::register_root(&root);
        Self(root)
    }

    fn dir(&self) -> PathBuf {
        self.0.join("log")
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        sim_fs::unregister_root(&self.0);
    }
}

/// Append records one at a time and return how many were acknowledged.
async fn append_until_refused(log: &DiskLog, from: Offset, count: u64) -> (u64, Result<()>) {
    for offset in from..from + count {
        if let Err(err) = log.append(&[numbered(offset)]).await {
            return (offset, Err(err));
        }
    }
    (from + count, Ok(()))
}

/// A background rollover fails after the append that started it returned.
async fn poisoned_soon(log: &DiskLog) -> bool {
    for _ in 0..200 {
        if log.is_poisoned() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    false
}

/// Fail each flush of `operation` in turn. `operation` returns the tail it
/// was acknowledged up to and its result; `reopened` checks the state the
/// log comes back with. Returns how many flush sites were failed.
async fn every_flush_site<Op, Fut>(name: &str, operation: Op, reopened: impl Fn(&DiskLog)) -> u64
where
    Op: Fn(DiskLog) -> Fut,
    Fut: Future<Output = (DiskLog, u64, Result<()>)>,
{
    every_flush_site_after(name, async |_| {}, operation, reopened).await
}

/// [`every_flush_site`], with `prepare` run before the fault is armed.
async fn every_flush_site_after<Op, Fut>(
    name: &str,
    prepare: impl AsyncFn(&DiskLog),
    operation: Op,
    reopened: impl Fn(&DiskLog),
) -> u64
where
    Op: Fn(DiskLog) -> Fut,
    Fut: Future<Output = (DiskLog, u64, Result<()>)>,
{
    for skip in 0.. {
        let sim = Sim::new(name, skip);
        let log = DiskLog::open(sim.dir(), KEY, config()).expect("open");
        let (acknowledged, written) = append_until_refused(&log, 0, BEFORE).await;
        written.expect("append before the fault");
        assert_eq!(acknowledged, BEFORE);
        prepare(&log).await;

        sim_fs::fail_flush(&sim.0, skip).expect("arm");
        let (log, acknowledged, outcome) = operation(log).await;
        // A background rollover the operation started may still be flushing.
        let poisoned = poisoned_soon(&log).await;
        if !sim_fs::flush_failed(&sim.0).expect("disarm") {
            outcome.unwrap_or_else(|err| panic!("{name}: failed with no flush failing: {err}"));
            assert!(!log.is_poisoned(), "{name}: poisoned with no flush failing");
            return skip;
        }

        assert!(
            poisoned,
            "{name}: flush {skip} failed and the log carried on (returned {outcome:?})"
        );
        let refused = log.append(&[numbered(acknowledged)]).await;
        assert!(
            matches!(refused, Err(StorageError::Poisoned { .. })),
            "{name}: flush {skip} failed and a later append got {refused:?}"
        );
        assert!(
            matches!(log.sync().await, Err(StorageError::Poisoned { .. })),
            "{name}: flush {skip} failed and a later sync was not refused"
        );

        // The kernel may have dropped what the failed flush was asked to
        // keep. Reopening reads back what reached the disk.
        drop(log);
        sim_fs::crash(&sim.0, skip).expect("crash");
        let log = DiskLog::open(sim.dir(), KEY, config())
            .unwrap_or_else(|err| panic!("{name}: reopen after flush {skip} failed: {err}"));
        assert!(!log.is_poisoned());
        // From the oldest record retention left.
        let base = log.readable_base();
        let records = log
            .read_range(ReadRange {
                start: base,
                max_bytes: usize::MAX,
            })
            .await
            .expect("read")
            .records;
        let kept: Vec<_> = records
            .iter()
            .filter(|record| record.offset < acknowledged)
            .collect();
        assert_eq!(
            kept.len() as u64,
            acknowledged.saturating_sub(base),
            "{name}: flush {skip} failed and the acknowledged records from {base} to \
             {acknowledged} did not all come back"
        );
        for (record, offset) in kept.iter().zip(base..) {
            assert_eq!(record.offset, offset, "{name}: gap or reorder");
            assert_eq!(record.payload.as_ref(), payload(offset).as_slice());
        }
        reopened(&log);
        log.append(&[numbered(acknowledged)])
            .await
            .expect("append after reopen");
    }
    unreachable!()
}

/// A state write that hit the failed flush says so itself.
fn state_write(outcome: Result<()>) -> Result<()> {
    assert!(
        matches!(outcome, Ok(()) | Err(StorageError::SyncFailed(_))),
        "{outcome:?}"
    );
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_of_an_append_poisons_the_log() {
    let sites = every_flush_site(
        "append",
        |log| async move {
            let (acknowledged, outcome) = append_until_refused(&log, BEFORE, 1).await;
            (log, acknowledged, outcome)
        },
        |_| {},
    )
    .await;
    assert!(sites >= 1, "an acknowledged append flushes");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_during_a_rollover_poisons_the_log() {
    let sites = every_flush_site(
        "rollover",
        |log| async move {
            // Enough to roll the segment more than once.
            let (acknowledged, outcome) = append_until_refused(&log, BEFORE, 14).await;
            (log, acknowledged, outcome)
        },
        |_| {},
    )
    .await;
    // The appends' own flushes, and for each roll the seal, the index, the
    // new segment and the directory.
    assert!(sites > 14, "only {sites} flushes in two rollovers");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_of_a_vote_poisons_the_log() {
    let sites = every_flush_site(
        "vote",
        |log| async move {
            let outcome = log.accept_generation(4, Some("a")).await.map(|_| ());
            (log, BEFORE, state_write(outcome))
        },
        |log| match log.accepted_generation() {
            0 => {}
            4 => assert!(matches!(log.accepted_leader().as_deref(), None | Some("a"))),
            other => panic!("reopened at generation {other}"),
        },
    )
    .await;
    assert_eq!(sites, 4, "the ballot and the replica state");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_of_the_commit_offset_poisons_the_log() {
    let sites = every_flush_site(
        "commit-offset",
        |log| async move {
            // Written behind, so the call itself does not fail.
            let outcome = log.advance_commit_offset(BEFORE).await;
            (log, BEFORE, outcome)
        },
        |log| assert!(log.commit_offset() <= BEFORE),
    )
    .await;
    assert_eq!(sites, 2, "the temporary and the directory");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_of_the_generation_history_poisons_the_log() {
    let sites = every_flush_site(
        "generations",
        |log| async move {
            let outcome = log.record_generation(2, BEFORE).map(|_| ());
            (log, BEFORE, state_write(outcome))
        },
        |_| {},
    )
    .await;
    assert_eq!(sites, 2, "the temporary and the directory");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_during_a_truncation_poisons_the_log() {
    let sites = every_flush_site(
        "truncate",
        |log| async move {
            // Nothing below the commit offset is cut, so every record stays
            // acknowledged only up to the cut.
            let outcome = log.truncate(BEFORE - 2).await;
            (log, BEFORE - 2, outcome)
        },
        |_| {},
    )
    .await;
    assert!(sites >= 2, "only {sites} flushes in a truncation");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_during_a_seal_poisons_the_log() {
    let sites = every_flush_site(
        "seal",
        |log| async move {
            let outcome = log.seal().await.map(|_| ());
            (log, BEFORE, outcome)
        },
        |_| {},
    )
    .await;
    // The segment after it and the directory; the sealed segment was already
    // synced and its derived index is no longer fsynced (#3443).
    assert!(sites >= 2, "only {sites} flushes in a seal");
}

/// Enough records for several sealed segments, with every roll finished.
async fn fill_segments(log: &DiskLog) -> u64 {
    let (tail, written) = append_until_refused(log, BEFORE, 18).await;
    written.expect("append");
    log.sync().await.expect("sync");
    assert!(log.segments().len() >= 4, "{:?}", log.segments());
    tail
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_of_a_retention_removal_poisons_the_log() {
    let sites = every_flush_site_after(
        "retention",
        async |log| {
            fill_segments(log).await;
            log.set_retention(crate::log::Retention {
                bytes: Some(2 * 4096),
                age: None,
            })
            .expect("bounds");
        },
        |log| async move {
            let outcome = log.enforce_retention_now().await;
            if let Ok(outcome) = &outcome {
                assert!(outcome.segments_deleted > 0, "{outcome:?}");
            }
            (log, BEFORE + 18, outcome.map(|_| ()))
        },
        |_| {},
    )
    .await;
    assert!(sites >= 1, "a removal syncs the directory");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_flush_of_a_removal_below_the_floor_poisons_the_log() {
    // The trim is the last record, so everything before it is numbered.
    const TRIM_AT: u64 = BEFORE + 18;
    let sites = every_flush_site_after(
        "floor",
        async |log| {
            fill_segments(log).await;
            let trim = AppendRecord {
                mark: RecordMark::Trim { floor: 12 },
                ..numbered(TRIM_AT)
            };
            log.append(&[trim]).await.expect("trim");
            assert_eq!(log.readable_base(), 12);
        },
        |log| async move {
            let outcome = log.enforce_retention_now().await;
            if let Ok(outcome) = &outcome {
                assert!(outcome.segments_deleted > 0, "{outcome:?}");
            }
            (log, TRIM_AT, outcome.map(|_| ()))
        },
        |_| {},
    )
    .await;
    assert!(sites >= 1, "a removal syncs the directory");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_poisoned_log_refuses_state_writes() {
    let sim = Sim::new("state-writes", 0);
    let log = DiskLog::open(sim.dir(), KEY, config()).expect("open");
    sim_fs::fail_flush(&sim.0, 0).expect("arm");
    let failed = log.append(&[numbered(0)]).await;
    assert!(
        matches!(failed, Err(StorageError::SyncFailed(_))),
        "{failed:?}"
    );

    // The flush works again, and nothing may trust it.
    assert!(matches!(
        log.accept_generation(4, Some("a")).await,
        Err(StorageError::Poisoned { .. })
    ));
    assert!(matches!(
        log.record_generation(2, 0),
        Err(StorageError::Poisoned { .. })
    ));
    assert_eq!(log.accepted_generation(), 0);
}

/// What a readiness probe reports: the shard and what stopped it, which for
/// a truncation that failed without a flush failing is not a flush.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_poisoned_log_is_listed_with_its_cause() {
    let sim = Sim::new("listed", 0);
    let flushed = "t/ns/listed/0";
    let log = DiskLog::open(sim.dir(), flushed, config()).expect("open");
    sim_fs::fail_flush(&sim.0, 0).expect("arm");
    log.append(&[numbered(0)]).await.expect_err("flush");
    let listed = crate::disk_log::poisoned_logs();
    let entry = listed
        .iter()
        .find(|log| log.shard == flushed)
        .expect("listed");
    assert!(entry.reason.contains("sync"), "{}", entry.reason);
    assert!(!entry.raft);

    // A Raft log is marked as one, so the probe can leave it to its group.
    let raft = "t/ns/listed/2";
    let raft_config = LogConfig {
        raft_log: true,
        ..config()
    };
    let log = DiskLog::open(sim.0.join("raft"), raft, raft_config).expect("open");
    log.inner.poison("a flush failed (EIO)".to_string());
    let listed = crate::disk_log::poisoned_logs();
    let entry = listed.iter().find(|log| log.shard == raft).expect("listed");
    assert!(entry.raft);

    let rewound = "t/ns/listed/1";
    let log = DiskLog::open(sim.0.join("rewound"), rewound, config()).expect("open");
    let failed: Result<()> = Err(StorageError::Io(std::io::Error::other("unlink refused")));
    log.inner.poison_after_rewind(failed).expect_err("rewind");
    let listed = crate::disk_log::poisoned_logs();
    let entry = listed
        .iter()
        .find(|log| log.shard == rewound)
        .expect("listed");
    assert_eq!(
        entry.reason,
        "a truncation or reset failed: io error: unlink refused"
    );
}

/// A node record whose file or directory sync failed is never retried: the
/// retry, and every later durable record in that directory, is refused, the
/// broker lists the record as failed, and it counts as a poisoned log. A
/// retried directory sync could succeed without making the rename durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_node_record_sync_is_not_retried() {
    use crate::run_state;
    use crate::storage_identity::StorageId;

    type Write = fn(&std::path::Path) -> Result<()>;
    let records: [(&str, Write); 13] = [
        ("registration", |root| {
            run_state::record_registration(root, 7)
        }),
        ("head-trimmed", run_state::record_head_trimmed),
        ("record-headers", run_state::record_headers_stored),
        ("replaced", |root| {
            run_state::record_replaced(root, StorageId::from_bytes([1; 16]), 3)
        }),
        ("lost-copy", |root| run_state::record_lost_copy(root, true)),
        ("rotated-ids", |root| {
            run_state::record_rotated_id(root, StorageId::from_bytes([2; 16]))
        }),
        ("last-rotation", |root| {
            run_state::record_rotation(
                root,
                run_state::Rotation {
                    to: StorageId::from_bytes([3; 16]),
                    from: StorageId::from_bytes([2; 16]),
                    bound: None,
                },
            )
        }),
        ("minted-id", |root| {
            run_state::record_mint(
                root,
                run_state::Mint {
                    id: StorageId::from_bytes([3; 16]),
                    bound: None,
                },
            )
        }),
        ("registered-at", |root| {
            run_state::record_dated_registration(
                root,
                run_state::Binding {
                    registered_at_millis: 7,
                    incarnation: 3,
                },
            )
        }),
        ("view", |root| {
            crate::controlplane_view::record(root, b"view")
        }),
        ("view-forgotten", crate::controlplane_view::forget),
        ("storage-id", |root| {
            crate::storage_identity::replace(root, [4; 16]).map(|_| ())
        }),
        ("run-token", |root| {
            run_state::witness::witness(root, None, None, [3; 16]).map(|_| ())
        }),
    ];
    for (name, write) in records {
        // Each of the record's syncs in turn: the file's, then the
        // directory's.
        for skip in 0.. {
            let sim = Sim::new(&format!("record-{name}"), skip);
            crate::fs::create_dir_all(&sim.0).expect("root");
            sim_fs::fail_flush(&sim.0, skip).expect("arm");
            let written = write(&sim.0);
            if !sim_fs::flush_failed(&sim.0).expect("disarm") {
                written.unwrap_or_else(|err| panic!("{name}: failed with no flush failing: {err}"));
                assert!(skip > 0, "{name}: no flush");
                break;
            }
            let failed = written.expect_err("the failed sync was reported as written");
            assert!(failed.is_sync_failure(), "{name}, flush {skip}: {failed}");
            assert!(
                run_state::stopped_by(&sim.0).is_some(),
                "{name}, flush {skip}: not listed as failed"
            );
            assert!(crate::disk_log::any_log_poisoned());

            // The flush works again, and nothing may trust it.
            let retried = write(&sim.0)
                .err()
                .unwrap_or_else(|| panic!("{name}, flush {skip}: written again"));
            assert!(retried.is_sync_failure(), "{name}, flush {skip}: {retried}");
            let other = run_state::record_lost_copy(&sim.0, false).expect_err("another record");
            assert!(other.is_sync_failure(), "{name}, flush {skip}: {other}");
        }
    }
}

/// The incarnation record is written once and then found in place, so a
/// retry after a failed sync of it must be refused rather than find it there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_incarnation_record_sync_is_not_retried() {
    use crate::incarnation::marker;

    for skip in 0.. {
        let sim = Sim::new("in-play", skip);
        crate::fs::create_dir_all(&sim.0).expect("root");
        sim_fs::fail_flush(&sim.0, skip).expect("arm");
        let written = marker::record_in_play(&sim.0);
        if !sim_fs::flush_failed(&sim.0).expect("disarm") {
            written.expect("no flush failing");
            assert!(skip > 0, "no flush");
            break;
        }
        written.expect_err("the failed sync was reported as written");
        let retried = marker::record_in_play(&sim.0)
            .err()
            .unwrap_or_else(|| panic!("flush {skip}: written again"));
        assert!(retried.is_sync_failure(), "flush {skip}: {retried}");
    }
}

/// **A vote is not saved on a directory sync that passed after another
/// failed.** Linux reports a writeback error to one fsync, so the ballot's
/// own sync of the directory passes while the rename that saved it may not
/// be on disk. Granting the vote could let the node vote twice in one term
/// after a power cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vote_after_a_failed_directory_sync_is_refused() {
    let sim = Sim::new("vote", 0);
    let log = DiskLog::open(sim.dir(), KEY, config()).expect("open");
    log.save_vote(1, "b1", false).await.expect("a first vote");
    sim_fs::fail_flush(&sim.0, 0).expect("arm");
    // Another sync of the directory, whose caller has not stopped the log
    // yet: a state file's, or a background roll's.
    crate::io::sync_dir(&sim.dir()).expect_err("the armed failure");
    assert!(sim_fs::flush_failed(&sim.0).expect("disarm"));

    let saved = log.save_vote(2, "b2", false).await;
    assert!(
        saved.is_err(),
        "a vote was saved after a failed sync: {saved:?}"
    );
    assert!(log.is_poisoned(), "the log is not poisoned");
}

/// **A log opened again over a closed one waits for the old log's syncs.**
/// Close lets the directory go while clones of the log are still alive, and
/// one of them then syncs the directory and takes the one-time EIO. A vote in
/// the new log must not pass on its own sync of the directory beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reopened_log_waits_for_an_old_clones_failed_sync() {
    use std::time::Duration;

    let sim = Sim::new("reopen-clone", 0);
    let old = DiskLog::open(sim.dir(), KEY, config()).expect("open");
    old.save_vote(1, "b1", false).await.expect("a first vote");
    old.close().await.expect("close");
    // A clone's late sync of the directory, such as a cache snapshot's.
    let (parked, release) = crate::io::dir_syncs::tests::park_next(&sim.dir());
    sim_fs::fail_flush(&sim.0, 0).expect("arm");
    let dir = sim.dir();
    let syncing = std::thread::spawn(move || crate::io::sync_dir(&dir));
    parked
        .recv_timeout(Duration::from_secs(10))
        .expect("the old log's sync parked");

    let dir = sim.dir();
    let voting = tokio::spawn(async move {
        let log = DiskLog::open(dir, KEY, config())?;
        log.save_vote(2, "b2", false).await
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let early = voting.is_finished();
    drop(release);

    assert!(
        syncing.join().expect("thread").is_err(),
        "the armed failure"
    );
    assert!(
        !early,
        "the new log's vote returned beside the old log's sync"
    );
    let saved = voting.await.expect("task");
    assert!(
        saved.is_err(),
        "a vote was saved after the old log's sync failed: {saved:?}"
    );
    assert!(sim_fs::flush_failed(&sim.0).expect("root"));
    drop(old);
}

/// **A log opened over a closed, poisoned one starts clean while a clone
/// of it lives.** The old log's directory sync failed and poisoned it, and
/// the new log's open cuts back to the durable mark, so that open must not
/// fail on the old failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reopen_over_a_live_clone_of_a_poisoned_log_starts_clean() {
    let sim = Sim::new("reopen-poisoned", 0);
    let old = DiskLog::open(sim.dir(), KEY, config()).expect("open");
    old.save_vote(1, "b1", false).await.expect("a first vote");
    sim_fs::fail_flush(&sim.0, 0).expect("arm");
    crate::io::sync_dir(&sim.dir()).expect_err("the armed failure");
    old.save_vote(2, "b2", false)
        .await
        .expect_err("a vote after the failure");
    assert!(old.is_poisoned(), "the log is not poisoned");
    let _ = old.close().await;

    let reopened = DiskLog::open(sim.dir(), KEY, config());
    let reopened = match reopened {
        Ok(log) => log,
        Err(error) => panic!("a clean reopen failed on the old log's failure: {error}"),
    };
    reopened
        .save_vote(3, "b3", false)
        .await
        .expect("a vote in the reopened log");
    assert!(sim_fs::flush_failed(&sim.0).expect("root"));
    drop(old);
}

/// **A reopen that fails before its recovery is through leaves the failure
/// standing.** A closed, poisoned log's clone lives on. Its sync of the
/// directory after the failed open must still fail: nothing took care of
/// what the failure dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_reopen_leaves_the_old_failure_standing() {
    let sim = Sim::new("reopen-fails", 0);
    let old = DiskLog::open(sim.dir(), KEY, config()).expect("open");
    old.save_vote(1, "b1", false).await.expect("a first vote");
    sim_fs::fail_flush(&sim.0, 0).expect("arm");
    crate::io::sync_dir(&sim.dir()).expect_err("the armed failure");
    old.save_vote(2, "b2", false)
        .await
        .expect_err("a vote after the failure");
    let _ = old.close().await;

    let manifest = crate::disk_log::offload::manifest::path_in(&sim.dir());
    crate::fs::write(&manifest, b"not a manifest").expect("write");
    DiskLog::open(sim.dir(), KEY, config()).expect_err("an open that cannot recover");
    let synced = crate::io::sync_dir(&sim.dir());
    assert!(
        synced.is_err(),
        "a clone's sync passed after a failed reopen: {synced:?}"
    );

    crate::fs::remove_file(&manifest).expect("remove");
    let reopened = DiskLog::open(sim.dir(), KEY, config()).expect("a reopen that recovers");
    reopened
        .save_vote(3, "b3", false)
        .await
        .expect("a vote in the reopened log");
    assert!(sim_fs::flush_failed(&sim.0).expect("root"));
    drop(old);
}
