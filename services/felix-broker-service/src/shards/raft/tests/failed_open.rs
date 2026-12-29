//! A copy that cannot open is counted, reported and shown with its error.

use super::short_placement::Gauges;
use super::*;

/// Flip one byte of the first entry of `dir`'s log, which a clean close
/// synced, and return a closure that puts it back.
fn damage_log(dir: &Path) -> impl FnOnce() {
    let segment = std::fs::read_dir(dir)
        .expect("directory")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "frames"))
        .min()
        .expect("a segment");
    let sound = std::fs::read(&segment).expect("read the segment");
    let mut damaged = sound.clone();
    let first = felix_storage::segment::frame::FRAME_SEGMENT_HEADER_LEN as usize;
    damaged[first + 10] ^= 0xff;
    std::fs::write(&segment, damaged).expect("damage the segment");
    move || std::fs::write(&segment, sound).expect("repair the segment")
}

/// The exit status of `felix-broker inspect segments` over the data directory.
fn inspect(root: &Path) -> u8 {
    crate::inspect::run(vec!["segments".into(), root.display().to_string()])
}

/// **A one-copy shard whose log is damaged is refused, and everything an
/// operator looks at says so:** the failure is counted, the gauge the alert
/// reads names one shard, and `shard_inspect` answers `failed` with the
/// error. All of it clears once the log opens again.
#[tokio::test]
async fn a_damaged_log_is_counted_and_shown_with_its_error() {
    let gauges = Gauges::default();
    let _recorder = metrics::set_default_local_recorder(&gauges);
    let root = tempfile::tempdir().expect("tempdir");
    let orders = key("orders", 0);
    let dir = {
        let broker = broker(root.path()).await;
        let shards = shards(&broker);
        lead_orders(&shards).await;
        for sequence in 0..4 {
            write_batch(&shards, &orders, 7, sequence, b"record").await;
        }
        shards.shutdown().await;
        orders_dir(&broker)
    };
    assert_eq!(gauges.get(OPEN_FAILED), Some(0.0));
    assert_eq!(inspect(root.path()), 0);
    let repair = damage_log(&dir);
    assert_eq!(inspect(root.path()), crate::inspect::EXIT_DAMAGED);

    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let engine = engine(&shards);
    // Wait past the actual backoff recorded for this failed open (`max(1s << tries, 10 * took)`).
    // On a loaded CI runner, `10 * took` can exceed a fixed 1.2s sleep.
    let pass_after_backoff = || async {
        let not_before = shards.failed_opens.lock().not_before(&orders);
        if let Some(at) = not_before {
            tokio::time::sleep_until(at + Duration::from_millis(20)).await;
        }
        shards
            .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
            .await;
    };
    pass_after_backoff().await;
    assert!(shards.shard_for(&orders).is_none(), "the shard is refused");

    let failures = crate::shards::lifecycle::metrics::OPEN_FAILURES_TOTAL;
    assert_eq!(gauges.get(failures), Some(1.0));
    assert_eq!(gauges.get(OPEN_FAILED), Some(1.0));
    let error = engine.open_failure(&orders).expect("the failure is kept");
    assert!(error.contains("checksum mismatch"), "{error}");

    // A pass right after does not read the log again.
    shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    assert_eq!(gauges.get(failures), Some(1.0));
    assert_eq!(gauges.get(OPEN_FAILED), Some(1.0));

    // Tried and counted again once its wait is over, still one shard.
    pass_after_backoff().await;
    assert_eq!(gauges.get(failures), Some(2.0));
    assert_eq!(gauges.get(OPEN_FAILED), Some(1.0));

    repair();
    pass_after_backoff().await;
    assert!(shards.shard_for(&orders).is_some(), "the shard opened");
    assert_eq!(engine.open_failure(&orders), None);
    assert_eq!(gauges.get(OPEN_FAILED), Some(0.0));
    shards.shutdown().await;
}

/// A shard that leaves this broker is no longer reported as failed.
#[tokio::test]
async fn a_failed_shard_that_leaves_is_forgotten() {
    let gauges = Gauges::default();
    let _recorder = metrics::set_default_local_recorder(&gauges);
    let root = tempfile::tempdir().expect("tempdir");
    let orders = key("orders", 0);
    let dir = {
        let broker = broker(root.path()).await;
        let shards = shards(&broker);
        lead_orders(&shards).await;
        shards.shutdown().await;
        orders_dir(&broker)
    };
    // A log from before copy ids, which is refused as carried over.
    std::fs::remove_file(dir.join("raft-copy")).expect("no copy file");
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let engine = engine(&shards);
    shards
        .take(&mut assignments([assigned(orders.clone(), INCARNATION)]))
        .await;
    assert_eq!(gauges.get(OPEN_FAILED), Some(1.0));
    let error = engine.open_failure(&orders).expect("the failure is kept");
    assert!(error.contains("no copy id"), "{error}");

    shards.take(&mut assignments([])).await;
    assert_eq!(engine.open_failure(&orders), None);
    assert_eq!(gauges.get(OPEN_FAILED), Some(0.0));
    shards.shutdown().await;
}

/// **A damaged copy whose shard moved away is no longer reported.** The feed
/// still carries the shard while other brokers hold it, and nothing opens the
/// copy here again, so the alert would never clear.
#[tokio::test]
async fn a_failed_copy_placement_moved_away_from_is_not_reported() {
    let gauges = Gauges::default();
    let _recorder = metrics::set_default_local_recorder(&gauges);
    let root = tempfile::tempdir().expect("tempdir");
    let orders = key("orders", 0);
    let dir = {
        let broker = broker(root.path()).await;
        let shards = shards(&broker);
        lead_orders(&shards).await;
        for sequence in 0..4 {
            write_batch(&shards, &orders, 7, sequence, b"record").await;
        }
        shards.shutdown().await;
        orders_dir(&broker)
    };
    drop(damage_log(&dir));
    let broker = broker(root.path()).await;
    let shards = shards(&broker);
    let engine = engine(&shards);
    let here = assigned(orders.clone(), INCARNATION);
    shards.take(&mut assignments([here.clone()])).await;
    assert_eq!(gauges.get(OPEN_FAILED), Some(1.0));

    let moved = ShardAssignment {
        leader: "broker-b".to_string(),
        replicas: vec!["broker-b".to_string()],
        generation: 2,
        ..here.clone()
    };
    shards.take(&mut assignments([moved])).await;
    assert_eq!(engine.open_failure(&orders), None);
    assert_eq!(gauges.get(OPEN_FAILED), Some(0.0));

    // Moved back before it was mended, it is missed again.
    shards
        .take(&mut assignments([ShardAssignment {
            generation: 3,
            ..here
        }]))
        .await;
    assert!(engine.open_failure(&orders).is_some());
    assert_eq!(gauges.get(OPEN_FAILED), Some(1.0));
    shards.shutdown().await;
}
