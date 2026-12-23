//! A copy of a busy cache taken after a backup point, as the runbook takes it.

use std::path::PathBuf;

use super::*;
use crate::restore::{Manifest, check_copies};
use crate::serving::cache_routing::{apply_cache_request, put_request};
use crate::serving::forward::ForwardCredential;
use crate::shards::routing::EngineShards;

/// A lone broker leading a cache that snapshots every eight entries, with
/// cache snapshots held back for `backup_hold` after a point.
async fn busy_cache(net: &Arc<Loopback>, backup_hold: Duration) -> (Member, ShardKey) {
    let sessions = ShardKey {
        kind: ShardKind::Cache,
        ..key("sessions", 0)
    };
    let root = tempfile::tempdir().expect("tempdir");
    let broker = cache_broker_of(root.path(), "sessions", 1).await;
    let config = RuntimeConfig {
        cache_snapshot_every: 8,
        cache_log_keep: 2,
        backup_hold,
        ..timers()
    };
    let member = Member::assemble_with(net, "broker-a", root, broker, no_fleet(), config);
    take_formed(&member.shards, assigned(sessions.clone(), INCARNATION)).await;
    until("the cache is led", || {
        member.shards.leading(&sessions).is_some()
    })
    .await;
    (member, sessions)
}

async fn put_many(member: &Member, from: u64, count: u64) {
    let ingress = ingress(&member.shards);
    for n in from..from + count {
        apply_cache_request(
            (&member.engine, Duration::from_secs(10)),
            Some(&ingress),
            None,
            &ForwardCredential::from(""),
            "t1",
            "ns",
            "sessions",
            &format!("k{n}"),
            put_request(bytes::Bytes::from(n.to_string()), None),
            None,
        )
        .await
        .expect("served");
    }
}

async fn point_of(member: &Member, key: &ShardKey) -> Manifest {
    let read = member
        .shards
        .backup_members()
        .await
        .into_iter()
        .find(|read| read.key == *key)
        .expect("listed");
    serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "name": "nightly",
        "shards": [{
            "tenant_id": "t1", "namespace": "ns", "name": "sessions", "shard": 0,
            "kind": "cache", "leader": "broker-a", "incarnation": INCARNATION,
            "end_term": read.end_term,
            "logs": { "records": read.committed_end.expect("led") }
        }]
    }))
    .expect("manifest")
}

/// Copy a live data directory in the runbook's order: the small files, then
/// the segments, oldest first.
fn copy_live(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("directory");
    let mut paths: Vec<PathBuf> = std::fs::read_dir(from)
        .expect("list")
        .map(|entry| entry.expect("entry").path())
        .collect();
    paths.sort_by_key(|path| {
        (
            path.extension().is_some_and(|ext| ext == "frames"),
            path.clone(),
        )
    });
    for path in paths {
        let target = to.join(path.file_name().expect("name"));
        if path.is_dir() {
            copy_live(&path, &target);
        } else {
            // A temporary can be renamed before it is read.
            let _ = std::fs::copy(&path, target);
        }
    }
}

/// The first file called `name` anywhere under `dir`.
fn find(dir: &Path, name: &str) -> Option<PathBuf> {
    std::fs::read_dir(dir).expect("dir").find_map(|entry| {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            find(&path, name)
        } else {
            (path.file_name()? == name).then_some(path)
        }
    })
}

/// **A cache under steady writes gives a copy that restores**: its snapshots
/// wait for the copy, the check passes it, and the restore cuts it. Once the
/// hold ends the cache snapshots and drops its log again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_cache_copied_after_the_point_can_be_restored() {
    let net = Arc::new(Loopback::default());
    let (member, sessions) = busy_cache(&net, Duration::from_secs(5)).await;
    put_many(&member, 0, 20).await;
    let manifest = point_of(&member, &sessions).await;
    put_many(&member, 20, 40).await;
    let backup = tempfile::tempdir().expect("tempdir");
    copy_live(member.root.path(), backup.path());
    let caches = Some("broker-a");
    assert_eq!(
        check_copies(&manifest, caches, backup.path(), &LogConfig::default())
            .expect("the copy can be cut back"),
        1
    );

    // Past the hold: the same copy taken now is refused.
    let late = tempfile::tempdir().expect("tempdir");
    let mut written = 60;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let refused = loop {
        put_many(&member, written, 20).await;
        written += 20;
        std::fs::remove_dir_all(late.path()).expect("clear");
        copy_live(member.root.path(), late.path());
        match check_copies(&manifest, caches, late.path(), &LogConfig::default()) {
            Err(err) => break err,
            Ok(_) => assert!(tokio::time::Instant::now() < deadline, "never snapshotted"),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(refused.to_string().contains("copy them again"), "{refused}");
    EngineShards::shutdown(&*member.shards).await;

    let broker = cache_broker_of(backup.path(), "sessions", 1).await;
    let storage = broker.durable_storage().cloned();

    // Without its `engine` file the copy would be opened as a record log.
    let engine = find(backup.path(), "engine").expect("a Raft copy");
    let mark = std::fs::read(&engine).expect("read");
    std::fs::remove_file(&engine).expect("remove");
    check_copies(&manifest, caches, backup.path(), &LogConfig::default()).expect_err("unmarked");
    let refused =
        crate::restore::restore(&manifest, caches, backup.path(), &broker, storage.clone())
            .await
            .expect_err("unmarked");
    assert!(
        refused.to_string().contains("no `engine` file"),
        "{refused:#}"
    );
    std::fs::write(&engine, mark).expect("put back");

    let cut = crate::restore::restore(&manifest, caches, backup.path(), &broker, storage)
        .await
        .expect("restore-point");
    assert_eq!(cut, 1);
}

/// **A copy that cannot be restored is reported when it is checked.** With
/// no hold, the cache snapshots past the point before the copy is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_spoiled_by_a_snapshot_is_reported() {
    let net = Arc::new(Loopback::default());
    let (member, sessions) = busy_cache(&net, Duration::ZERO).await;
    put_many(&member, 0, 20).await;
    let manifest = point_of(&member, &sessions).await;
    put_many(&member, 20, 60).await;
    EngineShards::shutdown(&*member.shards).await;
    let err = check_copies(&manifest, None, member.root.path(), &LogConfig::default())
        .expect_err("spoiled");
    assert!(err.to_string().contains("1 of 1 logs"), "{err}");

    let empty = tempfile::tempdir().expect("tempdir");
    let err = check_copies(&manifest, None, empty.path(), &LogConfig::default())
        .expect_err("nothing there");
    assert!(err.to_string().contains("nothing to check"), "{err}");
}
