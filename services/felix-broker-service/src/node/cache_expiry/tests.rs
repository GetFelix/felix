use std::time::Duration;

use bytes::Bytes;

use super::*;
use crate::test_support::leader::{CACHE, Leader, NAMESPACE, TENANT};

async fn expiring_entry(fixture: &Leader) {
    fixture
        .broker
        .cache()
        .put(
            TENANT,
            NAMESPACE,
            CACHE,
            0,
            "presence",
            Bytes::from_static(b"here"),
            Some(Duration::from_millis(1)),
        )
        .await
        .expect("put");
    tokio::time::sleep(Duration::from_millis(20)).await;
}

/// **A single-node broker writes the delete for an entry whose TTL passed.** A watch
/// hears only what reaches the log, so without it a member that stopped
/// refreshing its key stayed in every watcher's view.
#[tokio::test]
async fn the_leader_writes_a_delete_for_an_expired_entry() {
    let fixture = Leader::start().await;
    expiring_entry(&fixture).await;
    let log = fixture
        .broker
        .cache()
        .shard_log(TENANT, NAMESPACE, CACHE, 0)
        .await
        .expect("log");
    let before = felix_storage::log::AppendOnlyLog::tail_offset(&log)
        .await
        .expect("tail");

    expire_once(&fixture.broker, None).await;

    let after = felix_storage::log::AppendOnlyLog::tail_offset(&log)
        .await
        .expect("tail");
    assert_eq!(after, before + 1, "one delete record");
}

/// A cluster member writes none: its cache shards are Raft groups, whose
/// leader expires them.
#[tokio::test]
async fn a_cluster_member_writes_no_expiry_deletes() {
    let fixture = Leader::start().await;
    expiring_entry(&fixture).await;
    let log = fixture
        .broker
        .cache()
        .shard_log(TENANT, NAMESPACE, CACHE, 0)
        .await
        .expect("log");
    let before = felix_storage::log::AppendOnlyLog::tail_offset(&log)
        .await
        .expect("tail");

    expire_once(&fixture.broker, Some(&fixture.ingress)).await;

    let after = felix_storage::log::AppendOnlyLog::tail_offset(&log)
        .await
        .expect("tail");
    assert_eq!(after, before);
}
