//! The counter behaving as a fold, and as a log.
use super::*;
use crate::log::FsyncMode;

fn config() -> LogConfig {
    LogConfig {
        segment_size_bytes: 64 * 1024,
        index_spacing_bytes: 256,
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        ..LogConfig::default()
    }
}

fn store(dir: &std::path::Path) -> CounterStore {
    CounterStore::open(dir, config()).expect("open")
}

const T: &str = "t1";
const NS: &str = "ns";
const C: &str = "metrics";

/// The whole semantic: the sum is the fold over the deltas, negatives
/// included, and each add answers with the sum including itself.
#[tokio::test]
async fn the_sum_is_the_fold_over_the_deltas() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());

    let (sum, first) = store.add(T, NS, C, 0, "k", 5).await.expect("add");
    assert_eq!(sum, 5);
    let (sum, second) = store.add(T, NS, C, 0, "k", -2).await.expect("add");
    assert_eq!(sum, 3);
    assert!(second > first, "each delta consumes the next offset");
    assert_eq!(store.get(T, NS, C, 0, "k").await.expect("get"), Some(3));
}

/// Never-written and summed-to-zero are different answers.
#[tokio::test]
async fn an_untouched_counter_is_absent_not_zero() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());

    assert_eq!(store.get(T, NS, C, 0, "nothing").await.expect("get"), None);
    store.add(T, NS, C, 0, "k", 7).await.expect("add");
    store.add(T, NS, C, 0, "k", -7).await.expect("add");
    assert_eq!(
        store.get(T, NS, C, 0, "k").await.expect("get"),
        Some(0),
        "a counter whose deltas cancel exists, at zero",
    );
}

/// Two keys in one shard fold independently, and two scopes do too.
#[tokio::test]
async fn keys_and_scopes_fold_independently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());

    store.add(T, NS, C, 0, "a", 1).await.expect("add");
    store.add(T, NS, C, 0, "b", 10).await.expect("add");
    store.add(T, NS, "other", 0, "a", 100).await.expect("add");

    assert_eq!(store.get(T, NS, C, 0, "a").await.expect("get"), Some(1));
    assert_eq!(store.get(T, NS, C, 0, "b").await.expect("get"), Some(10));
    assert_eq!(
        store.get(T, NS, "other", 0, "a").await.expect("get"),
        Some(100)
    );
}

/// **The sum survives a restart.** Nothing in memory is trusted: the fold is
/// rebuilt from the log, exactly as the cache index is.
#[tokio::test]
async fn the_sum_survives_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let store = store(dir.path());
        store.add(T, NS, C, 0, "k", 41).await.expect("add");
        store.add(T, NS, C, 0, "k", 1).await.expect("add");
        store.shutdown().await.expect("shutdown");
    }
    let reopened = store(dir.path());
    assert_eq!(reopened.get(T, NS, C, 0, "k").await.expect("get"), Some(42));
}

/// **Compaction changes neither the observable sum nor the log's numbering.**
/// The acceptance regression of #350: enough overwriting to force compaction,
/// then the sum is what the deltas say and the next offset continues past the
/// reclaimed history rather than restarting at zero.
#[tokio::test]
async fn compaction_moves_neither_the_sum_nor_the_offsets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());

    // Small records, so the floor is crossed by count; every add lands on one
    // key, so the live set is one checkpoint and the ratio trips.
    let mut expected: i64 = 0;
    let mut last_offset = 0;
    for i in 0..4000i64 {
        let delta = if i % 3 == 0 { -1 } else { 2 };
        expected += delta;
        let (sum, offset) = store.add(T, NS, C, 0, "hot", delta).await.expect("add");
        assert_eq!(sum, expected, "the running answer drifted at add {i}");
        assert!(
            offset >= last_offset,
            "offset went backwards across compaction: {offset} after {last_offset}",
        );
        last_offset = offset;
    }
    store.compactor.idle().await;

    let shard = store.shard(T, NS, C, 0).expect("shard");
    let state = shard.state.lock().await;
    assert!(
        state.index.log_bytes < 4000 * 24,
        "the log was never compacted: {} bytes",
        state.index.log_bytes,
    );
    drop(state);

    assert_eq!(
        store.get(T, NS, C, 0, "hot").await.expect("get"),
        Some(expected),
    );

    // And the whole thing still reopens to the same answer: the checkpoint on
    // disk is the fold, restated.
    store.shutdown().await.expect("shutdown");
    drop((shard, store));
    let reopened = CounterStore::open(dir.path(), config()).expect("reopen");
    assert_eq!(
        reopened.get(T, NS, C, 0, "hot").await.expect("get"),
        Some(expected),
    );
}

/// **An add never waits on compaction.** Compaction is held indefinitely, and
/// every add, including the one that crosses the threshold, still completes.
#[tokio::test]
async fn adds_do_not_wait_on_a_slow_compaction() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());
    store.compactor.hold();

    for i in 0..4000i64 {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            store.add(T, NS, C, 0, "hot", 1),
        )
        .await
        .unwrap_or_else(|_| panic!("add {i} waited on compaction"))
        .expect("add");
    }

    store.compactor.release();
    store.compactor.idle().await;
    let shard = store.shard(T, NS, C, 0).expect("shard");
    let log_bytes = shard.state.lock().await.index.log_bytes;
    assert!(
        log_bytes < 4000 * 24,
        "the held compaction never ran once released: {log_bytes} bytes",
    );
    assert_eq!(
        store.get(T, NS, C, 0, "hot").await.expect("get"),
        Some(4000)
    );
}

/// A pass trims the head and the sums survive it, a crash partway through it,
/// and a restart. The crash is a pass stopped after its first batch of
/// checkpoints, which is what a process death between batches leaves.
#[tokio::test]
async fn a_crash_mid_compaction_keeps_every_sum() {
    let dir = tempfile::tempdir().expect("tempdir");
    let keys = 3 * crate::compaction::COPY_BATCH;
    let dir = {
        let store = store(dir.path());
        for round in 0..3i64 {
            for key in 0..keys {
                store
                    .add(T, NS, C, 0, &format!("c{key}"), round + key as i64)
                    .await
                    .expect("add");
            }
        }
        store.compactor.hold();
        let shard = store.shard(T, NS, C, 0).expect("shard");
        let pass = tokio::spawn(async move { shard.compact().await });
        // Let the pass seal its cut and park on the budget, then stop it the
        // way a dying process would: nothing after this point happens.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        pass.abort();
        let _ = pass.await;
        store.compactor.kill().await;
        crate::disk_log::dir_lock::crash_image(dir.path())
    };

    let expected = |key: usize| 3 + 3 * key as i64;
    let reopened = store(dir.path());
    for key in 0..keys {
        assert_eq!(
            reopened
                .get(T, NS, C, 0, &format!("c{key}"))
                .await
                .expect("get"),
            Some(expected(key)),
        );
    }

    let shard = reopened.shard(T, NS, C, 0).expect("shard");
    let tail_before = shard.current_log().await.tail_offset().await.expect("tail");
    shard
        .compact()
        .await
        .expect("a later pass finishes the job");
    assert!(shard.current_log().await.base_offset() >= tail_before);
    reopened.shutdown().await.expect("shutdown");
    drop((shard, reopened));

    let again = store(dir.path());
    for key in 0..keys {
        assert_eq!(
            again
                .get(T, NS, C, 0, &format!("c{key}"))
                .await
                .expect("get"),
            Some(expected(key)),
            "a sum moved across compaction and a restart",
        );
    }
}

/// The fold catches up with records that reached the log without going
/// through `add` — a shipped follower's log, later asked for the sum.
#[tokio::test]
async fn the_fold_catches_up_with_records_appended_behind_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());
    store.add(T, NS, C, 0, "k", 1).await.expect("add");

    // Write to the shard's log directly, as replication does.
    let log = store.shard_log(T, NS, C, 0).await.expect("log");
    log.append(&[crate::log::AppendRecord {
        payload: CounterOp::Delta {
            key: "k".to_string(),
            delta: 9,
        }
        .encode(),
        timestamp_micros: 1,
        mark: Default::default(),
        publisher: None,
        headers: None,
    }])
    .await
    .expect("append behind the fold");

    assert_eq!(
        store.get(T, NS, C, 0, "k").await.expect("get"),
        Some(10),
        "the fold trusted itself instead of the log",
    );
}

/// A generation-start record in a counter log is stepped over, not folded as
/// a delta or reported as corruption.
#[tokio::test]
async fn the_fold_steps_over_a_generation_start_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());
    store.add(T, NS, C, 0, "k", 1).await.expect("add");

    let log = store.shard_log(T, NS, C, 0).await.expect("log");
    log.append(&[
        crate::log::AppendRecord {
            payload: bytes::Bytes::copy_from_slice(&4u64.to_be_bytes()),
            timestamp_micros: 1,
            mark: crate::log::RecordMark::GenerationStart,
            publisher: None,
            headers: None,
        },
        crate::log::AppendRecord {
            payload: CounterOp::Delta {
                key: "k".to_string(),
                delta: 9,
            }
            .encode(),
            timestamp_micros: 1,
            mark: Default::default(),
            publisher: None,
            headers: None,
        },
    ])
    .await
    .expect("append behind the fold");

    assert_eq!(store.get(T, NS, C, 0, "k").await.expect("get"), Some(10));
}

/// Membership and counter-kind records are not folded as deltas. A counter
/// delta record would add 9 to `k` if the fold read it as one.
#[tokio::test]
async fn the_fold_steps_over_membership_and_counter_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());
    store.add(T, NS, C, 0, "k", 1).await.expect("add");

    let log = store.shard_log(T, NS, C, 0).await.expect("log");
    let delta = CounterOp::Delta {
        key: "k".to_string(),
        delta: 9,
    }
    .encode();
    let records: Vec<_> = [
        crate::log::RecordMark::Membership,
        crate::log::RecordMark::CounterDelta,
        crate::log::RecordMark::CounterCheckpoint,
    ]
    .into_iter()
    .map(|mark| crate::log::AppendRecord {
        payload: delta.clone(),
        timestamp_micros: 1,
        mark,
        publisher: None,
        headers: None,
    })
    .collect();
    log.append_at_generation_for_tests(&records, 1)
        .await
        .expect("append behind the fold");

    assert_eq!(store.get(T, NS, C, 0, "k").await.expect("get"), Some(1));
}

/// The forwarded-sum bytes round trip, and the wrong width is refused.
#[test]
fn a_forwarded_sum_round_trips() {
    assert_eq!(decode_sum(&encode_sum(-42)).expect("decode"), -42);
    assert_eq!(decode_sum(&encode_sum(i64::MAX)).expect("decode"), i64::MAX);
    assert!(decode_sum(b"seven").is_err());
}

/// A shard that moved away is closed, refuses work that found it before the
/// close, and comes back from disk with its sum.
#[tokio::test]
async fn a_closed_shard_is_refused_then_reopens_with_its_sum() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());
    store.add(T, NS, C, 0, "k", 5).await.expect("add");
    let old = store.shard_log(T, NS, C, 0).await.expect("log");
    let found = store.shard(T, NS, C, 0).expect("shard");

    store.close_shard(T, NS, C, 0).await.expect("close");
    assert!(old.is_closed());
    {
        let mut state = found.state.lock().await;
        assert!(matches!(
            found.ensure_index(&mut state).await,
            Err(StorageError::Closed(_))
        ));
    }

    assert_eq!(store.get(T, NS, C, 0, "k").await.expect("get"), Some(5));
    let (sum, _) = store.add(T, NS, C, 0, "k", 2).await.expect("add");
    assert_eq!(sum, 7);
    assert!(!store.shard_log(T, NS, C, 0).await.expect("log").is_closed());
}

/// A counter shard an older build left mid-swap opens with every sum.
#[tokio::test]
async fn a_shard_left_mid_swap_by_an_older_build_keeps_every_sum() {
    use crate::legacy_swap::fixture::{Stop, assert_no_siblings, old_swap};

    for stop in Stop::ALL {
        let root = tempfile::tempdir().expect("tempdir");
        let expected: Vec<(String, i64)> = (0..20).map(|i| (format!("k{i}"), 3 * i - 7)).collect();
        {
            let store = store(root.path());
            for (key, sum) in &expected {
                store.add(T, NS, C, 0, key, *sum + 1).await.expect("add");
                store.add(T, NS, C, 0, key, -1).await.expect("add");
            }
            store.shutdown().await.expect("shutdown");
        }
        let dir = layout::shard_dir(
            root.path(),
            &ShardKey {
                tenant: T.into(),
                namespace: NS.into(),
                stream: C.into(),
                shard: 0,
            },
        );
        let live = expected
            .iter()
            .map(|(key, sum)| {
                CounterOp::Checkpoint {
                    key: key.clone(),
                    sum: *sum,
                }
                .encode()
            })
            .collect();
        old_swap(&dir, config(), live, stop).await;

        let when = format!("after an old swap stopped at {stop:?}");
        let store = store(root.path());
        for (key, sum) in &expected {
            assert_eq!(
                store.get(T, NS, C, 0, key).await.expect("get"),
                Some(*sum),
                "{key} {when}",
            );
        }
        assert_no_siblings(&dir, &when);
        store.shutdown().await.expect("shutdown");
    }
}

/// **A sum forgotten after the log was cut is folded again from what is
/// left.** Folding on from the tail would keep the cut delta in the sum.
#[tokio::test]
async fn a_forgotten_sum_is_folded_from_the_log_as_it_now_is() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());
    store.add(T, NS, C, 0, "k", 5).await.expect("add");
    let (sum, _) = store.add(T, NS, C, 0, "k", 3).await.expect("add");
    assert_eq!(sum, 8);

    let log = store.shard_log(T, NS, C, 0).await.expect("log");
    crate::log::AppendOnlyLog::truncate(&log, 1)
        .await
        .expect("truncate");
    store.forget_index(T, NS, C, 0).await.expect("forget");

    assert_eq!(store.get(T, NS, C, 0, "k").await.expect("get"), Some(5));
}

/// Each incarnation of a cache's counters is its own log: 0 keeps the
/// directory it always had, a later one starts empty in a directory of its
/// own, and retiring one takes only its directories.
#[tokio::test]
async fn each_incarnation_has_its_own_directories() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());
    store.add(T, NS, C, 0, "k", 5).await.expect("add at 0");
    let legacy = layout::shard_dir(
        dir.path(),
        &ShardKey {
            tenant: T.into(),
            namespace: NS.into(),
            stream: C.into(),
            shard: 0,
        },
    );
    assert!(
        legacy.exists(),
        "incarnation 0 keeps the old directory name"
    );

    store.set_incarnation(T, NS, C, Some(7));
    assert_eq!(store.get(T, NS, C, 0, "k").await.expect("get"), None);
    store.add(T, NS, C, 0, "k", 2).await.expect("add at 7");
    let mut on_disk = store.dirs_on_disk(T, NS, C).await.expect("dirs");
    on_disk.sort();
    assert_eq!(on_disk, vec![(0, 0), (0, 7)]);

    store.retire(T, NS, C, 0).await.expect("retire 0");
    assert!(!legacy.exists(), "the retired directory is moved away");
    assert_eq!(
        store.dirs_on_disk(T, NS, C).await.expect("dirs"),
        vec![(0, 7)]
    );
    assert_eq!(store.get(T, NS, C, 0, "k").await.expect("get"), Some(2));
}

/// A retired scope, an unregistered one once registration is required, and a
/// request naming another incarnation open nothing and create nothing.
#[tokio::test]
async fn opens_only_the_registered_incarnation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());
    store.require_registration();
    assert!(matches!(
        store.add(T, NS, C, 0, "k", 1).await,
        Err(StorageError::Closed(_))
    ));
    store.set_incarnation(T, NS, C, Some(3));
    assert!(matches!(
        store.shard_log_for(T, NS, C, 0, None, 2).await,
        Err(StorageError::Closed(_))
    ));
    store
        .shard_log_for(T, NS, C, 0, None, 3)
        .await
        .expect("the registered incarnation opens");
    store.set_incarnation(T, NS, C, None);
    assert!(matches!(
        store.get(T, NS, C, 0, "k").await,
        Err(StorageError::Closed(_))
    ));
    assert_eq!(
        store.dirs_on_disk(T, NS, C).await.expect("dirs"),
        vec![(0, 3)]
    );
}

/// **A store left to engines opens no counter log**: an add is refused and
/// no directory is made.
#[tokio::test]
async fn a_store_left_to_engines_opens_no_counter_log() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = store(dir.path());
    store.leave_to_engines();
    store
        .add(T, NS, C, 0, "k", 1)
        .await
        .expect_err("opened a log");
    assert!(
        store
            .dirs_on_disk(T, NS, C)
            .await
            .expect("listed")
            .is_empty(),
        "made a directory"
    );
}

/// **Both counter ops round trip through their on-disk bytes**, at the
/// extremes of the value range and with an empty or multi-byte key.
#[test]
fn counter_records_round_trip() {
    for op in [
        CounterOp::Delta {
            key: "k".to_string(),
            delta: -1,
        },
        CounterOp::Delta {
            key: String::new(),
            delta: i64::MIN,
        },
        CounterOp::Checkpoint {
            key: "zähler".to_string(),
            sum: i64::MAX,
        },
    ] {
        let bytes = op.encode();
        assert_eq!(bytes[0], record::VERSION);
        assert_eq!(CounterOp::decode(&bytes).expect("decode"), op);
    }
}

/// The corruption a counter record's bytes decode to.
fn refused(bytes: Vec<u8>) -> (&'static str, u64, String) {
    let err = CounterOp::decode(&bytes::Bytes::from(bytes)).expect_err("refused");
    let message = err.to_string();
    match err.kind {
        crate::CorruptionKind::CounterRecord { detail, found } => (detail, found, message),
        other => panic!("not a counter record corruption: {other:?}"),
    }
}

/// **Every way a counter record can be unreadable is refused, never guessed
/// at**: a short header, another version, a key length that disagrees with
/// the record, a key that is not UTF-8, and an unknown op. A counter folded
/// over a misread record would be wrong forever after.
#[test]
fn unreadable_counter_records_are_refused() {
    let good = CounterOp::Delta {
        key: "key".to_string(),
        delta: 7,
    }
    .encode()
    .to_vec();

    let (detail, found, message) = refused(good[..record::HEADER_LEN - 1].to_vec());
    assert_eq!(detail, "is shorter than its fixed header");
    assert_eq!(found, record::HEADER_LEN as u64 - 1);
    assert_eq!(
        message,
        format!(
            "counter record is shorter than its fixed header ({})",
            record::HEADER_LEN - 1
        )
    );

    let mut other_version = good.clone();
    other_version[0] = record::VERSION + 1;
    let (detail, found, _) = refused(other_version);
    assert_eq!(detail, "version is not readable by this build");
    assert_eq!(found, u64::from(record::VERSION + 1));

    let mut long_key = good.clone();
    long_key.push(b'!');
    let (detail, found, _) = refused(long_key);
    assert_eq!(detail, "key length does not match the record");
    assert_eq!(found, 3, "the length the record claims");

    let mut not_utf8 = good.clone();
    let at = not_utf8.len() - 1;
    not_utf8[at] = 0xff;
    let (detail, _, _) = refused(not_utf8);
    assert_eq!(detail, "key is not valid UTF-8");

    let mut unknown_op = good;
    unknown_op[1] = 9;
    let (detail, found, _) = refused(unknown_op);
    assert_eq!(detail, "op is not one this build knows");
    assert_eq!(found, 9);
}
