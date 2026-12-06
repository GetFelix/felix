//! What a group gave up on, and whose it was.

use felix_storage::log::FsyncMode;

use super::*;

fn config() -> LogConfig {
    LogConfig {
        segment_size_bytes: 64 * 1024,
        index_spacing_bytes: 256,
        fsync_mode: FsyncMode::None,
        preallocate_segments: false,
        ..LogConfig::default()
    }
}

fn key(stream: &str, group: &str) -> GroupKey {
    GroupKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: stream.to_string(),
        shard: 0,
        group: group.to_string(),
    }
}

#[tokio::test]
async fn nothing_is_dead_lettered_to_begin_with() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = DeadLetters::open(dir.path(), config()).expect("open");

    assert_eq!(
        dead.list(&key("jobs", "workers")).await.expect("list"),
        Vec::<u64>::new(),
    );
}

/// A redrive is one durable state change on the entry: off the list, onto the
/// redriven set, and back to dead if the record is given up on again.
#[tokio::test]
async fn a_redrive_moves_an_entry_between_states() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key = key("jobs", "workers");
    {
        let dead = DeadLetters::open(dir.path(), config()).expect("open");
        dead.record(&key, 3).await.expect("record");
        dead.record(&key, 7).await.expect("record");
        assert!(dead.redrive(&key, 3).await.expect("redrive"));
        assert!(
            !dead.redrive(&key, 3).await.expect("again"),
            "redriven twice"
        );
        assert!(!dead.redrive(&key, 99).await.expect("unknown"));
        assert!(
            !dead.discard(&key, 3).await.expect("discard"),
            "owed and dropped"
        );
    }

    // Reopened, as a new leader would find it.
    let dead = DeadLetters::open(dir.path(), config()).expect("reopen");
    assert_eq!(dead.list(&key).await.expect("list"), vec![7]);
    assert_eq!(dead.redriven(&key).await.expect("redriven"), vec![3]);

    dead.record(&key, 3).await.expect("given up again");
    assert_eq!(dead.list(&key).await.expect("list"), vec![3, 7]);
    assert!(dead.redriven(&key).await.expect("redriven").is_empty());
    // Finishing a redrive leaves an entry that went back to dead alone.
    dead.finish_redrive(&key, 3).await.expect("finish");
    assert_eq!(dead.list(&key).await.expect("list"), vec![3, 7]);

    assert!(dead.redrive(&key, 7).await.expect("redrive"));
    dead.finish_redrive(&key, 7).await.expect("finish");
    assert!(dead.redriven(&key).await.expect("redriven").is_empty());
    assert_eq!(dead.list(&key).await.expect("list"), vec![3]);
}

#[tokio::test]
async fn recorded_offsets_come_back_in_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = DeadLetters::open(dir.path(), config()).expect("open");
    let key = key("jobs", "workers");

    for offset in [12u64, 3, 40] {
        dead.record(&key, offset).await.expect("record");
    }

    assert_eq!(dead.list(&key).await.expect("list"), vec![3, 12, 40]);
}

/// Recording the same offset twice is one dead letter, not two. A retry of the
/// pass that records it must not double-count.
#[tokio::test]
async fn recording_the_same_offset_twice_is_idempotent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = DeadLetters::open(dir.path(), config()).expect("open");
    let key = key("jobs", "workers");

    dead.record(&key, 7).await.expect("record");
    dead.record(&key, 7).await.expect("record");

    assert_eq!(dead.list(&key).await.expect("list"), vec![7]);
}

/// Two groups reading one stream fail on different records. Merging their dead
/// letters would have each answering for work the other gave up on.
#[tokio::test]
async fn two_groups_on_one_stream_keep_separate_dead_letters() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = DeadLetters::open(dir.path(), config()).expect("open");

    dead.record(&key("jobs", "alpha"), 1).await.expect("record");
    dead.record(&key("jobs", "beta"), 2).await.expect("record");

    assert_eq!(
        dead.list(&key("jobs", "alpha")).await.expect("list"),
        vec![1]
    );
    assert_eq!(
        dead.list(&key("jobs", "beta")).await.expect("list"),
        vec![2]
    );
}

/// And two streams read by a group of the same name stay separate too.
#[tokio::test]
async fn two_streams_keep_separate_dead_letters() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = DeadLetters::open(dir.path(), config()).expect("open");

    dead.record(&key("jobs", "workers"), 1)
        .await
        .expect("record");
    dead.record(&key("orders", "workers"), 2)
        .await
        .expect("record");

    assert_eq!(
        dead.list(&key("jobs", "workers")).await.expect("list"),
        vec![1]
    );
    assert_eq!(
        dead.list(&key("orders", "workers")).await.expect("list"),
        vec![2]
    );
}

/// A dead letter that vanished on restart would leave the record skipped with
/// nothing recording that it was ever tried.
#[tokio::test]
async fn dead_letters_survive_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key = key("jobs", "workers");

    {
        let dead = DeadLetters::open(dir.path(), config()).expect("open");
        dead.record(&key, 99).await.expect("record");
        dead.shutdown().await.expect("shutdown");
    }

    let reopened = DeadLetters::open(dir.path(), config()).expect("open");
    assert_eq!(reopened.list(&key).await.expect("list"), vec![99]);
}

/// A discarded offset is gone from the list, and discarding what was never
/// there is an answer.
#[tokio::test]
async fn a_discarded_offset_leaves_the_list() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dead = DeadLetters::open(dir.path(), config()).expect("open");
    let key = key("jobs", "workers");

    dead.record(&key, 5).await.expect("record");
    assert!(dead.discard(&key, 5).await.expect("discard"));
    assert_eq!(dead.list(&key).await.expect("list"), Vec::<u64>::new());
    assert!(
        !dead.discard(&key, 5).await.expect("discard again"),
        "discarding what is not there is an answer, not a repeat",
    );
}

/// Clearing from an offset drops the dead letters at or above it and keeps
/// the ones below and the redriven ones.
#[tokio::test]
async fn a_finished_clear_keeps_what_is_below_and_what_is_owed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key = key("jobs", "workers");
    let dead = DeadLetters::open(dir.path(), config()).expect("open");
    for offset in [2, 3, 5, 6, 8] {
        dead.record(&key, offset).await.expect("record");
    }
    assert!(dead.redrive(&key, 6).await.expect("redrive"));

    let clear = dead
        .begin_clear(&key, 5)
        .await
        .expect("begin")
        .expect("clear");
    // Begun is not cleared: the seek has not landed.
    assert_eq!(dead.list(&key).await.expect("list"), vec![2, 3, 5, 8]);
    assert_eq!(dead.finish_clear(&key, clear).await.expect("finish"), 2);
    assert_eq!(dead.list(&key).await.expect("list"), vec![2, 3]);
    assert_eq!(dead.redriven(&key).await.expect("redriven"), vec![6]);
}

/// A voided clear deletes nothing, and a clear with nothing at or above its
/// offset writes no marker.
#[tokio::test]
async fn a_voided_clear_keeps_every_dead_letter() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key = key("jobs", "workers");
    let dead = DeadLetters::open(dir.path(), config()).expect("open");
    for offset in [3, 5] {
        dead.record(&key, offset).await.expect("record");
    }
    assert!(dead.begin_clear(&key, 6).await.expect("begin").is_none());
    let clear = dead
        .begin_clear(&key, 4)
        .await
        .expect("begin")
        .expect("clear");
    let pending = dead
        .pending_clears(&key.tenant_id, &key.namespace, &key.stream, key.shard)
        .await
        .expect("pending");
    assert_eq!(pending, vec![(key.group.clone(), clear)]);
    dead.void_clear(&key, clear).await.expect("void");
    assert_eq!(dead.finish_clear(&key, clear).await.expect("finish"), 0);
    assert_eq!(dead.list(&key).await.expect("list"), vec![3, 5]);
}
