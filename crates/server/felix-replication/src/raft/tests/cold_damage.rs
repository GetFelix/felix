//! A damaged frame in an old sealed segment fails only the replica trying to
//! read it and is reported, while the leader keeps serving what it can (and
//! transfers leadership to another healthy voter when one exists) (#4019).

use super::identity::Roots;
use super::*;
use crate::raft::Target;

fn small_segment_config() -> LogConfig {
    LogConfig {
        segment_size_bytes: 512 * 1024,
        index_spacing_bytes: 16 * 1024,
        verify_all_on_open: false,
        ..log_config()
    }
}

/// Flip a byte inside a sealed frame body in the oldest `.frames` segment of
/// `dir`, so reading early entries from disk fails with a checksum mismatch.
fn corrupt_oldest_sealed_frame_body(dir: &Path) -> std::path::PathBuf {
    let mut segments: Vec<_> = std::fs::read_dir(dir)
        .expect("read shard dir")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().and_then(|e| e.to_str()) == Some("frames"))
        .collect();
    segments.sort();
    assert!(
        segments.len() >= 2,
        "expected at least one sealed and one active segment, found {segments:?}"
    );
    let oldest = segments[0].clone();
    let mut bytes = std::fs::read(&oldest).expect("read oldest sealed segment");
    assert!(
        bytes.len() > 256,
        "oldest sealed segment too small: {}",
        bytes.len()
    );
    bytes[160] ^= 0xff;
    std::fs::write(&oldest, bytes).expect("write damaged sealed segment");
    oldest
}

/// **A damaged cold frame fails only the replica catching up from it, is
/// reported, and does not stop a one-copy leader from serving the healthy
/// tail.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_cold_frame_fails_replica_catch_up_and_keeps_one_copy_leader_serving() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let cfg = small_segment_config();

    let opened_a = cluster
        .runtime("a")
        .open_copy(
            group(0),
            &roots.shard_dir("a"),
            cfg.clone(),
            &roots.roots["a"],
        )
        .await
        .expect("open a");
    let member_a = opened_a.member.clone();
    cluster
        .runtime("a")
        .initialize(&shard(0), BTreeSet::from([member_a.clone()]))
        .await
        .expect("init single copy");

    // Write > 4 MiB so the oldest sealed segment leaves the per-log tail cache
    // and a catching-up replica must read it from disk.
    let payload = Box::leak(vec![b'x'; 256 * 1024].into_boxed_slice());
    let mut last_written = 0;
    for _ in 0..24 {
        last_written = cluster.write(0, payload).await;
    }
    assert!(
        opened_a.log.segment_firsts().len() >= 2,
        "expected sealed segments"
    );

    corrupt_oldest_sealed_frame_body(&roots.shard_dir("a"));
    let _leader = cluster.elected(0).await;

    // Add a blank replica on broker b (e.g. RF raised 1 -> 2 or broker drain).
    let opened_b = cluster
        .runtime("b")
        .open_copy(
            group(0),
            &roots.shard_dir("b"),
            cfg.clone(),
            &roots.roots["b"],
        )
        .await
        .expect("open b");
    let term = cluster.runtime("a").status(&shard(0)).expect("status").term;
    let target = Target {
        voters: BTreeSet::from([member_a.clone(), opened_b.member.clone()]),
        version: TargetVersion {
            incarnation: 0,
            counter: 1,
        },
    };
    assert!(cluster.runtime("a").retarget(&shard(0), target, term));

    // Wait for cold-frame damage to be observed and for replica b to be marked
    // halted.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "cold-frame damage or halted follower was never reported: damage={:?} followers={:?}",
            cluster.runtime("a").cold_read_damage(&shard(0)),
            cluster.runtime("a").followers(&shard(0)),
        );
        assert_eq!(
            cluster.runtime("a").storage_failure(&shard(0)),
            None,
            "leader must not stop on a damaged cold frame"
        );
        let damaged = cluster.runtime("a").cold_read_damage(&shard(0));
        let b_halted = cluster
            .runtime("a")
            .followers(&shard(0))
            .unwrap_or_default()
            .into_iter()
            .find(|f| f.member == opened_b.member)
            .and_then(|f| f.halted);
        if let (Some(damage), Some(halted)) = (damaged, b_halted) {
            assert!(
                damage.error.contains("checksum"),
                "unexpected damage error: {}",
                damage.error
            );
            assert!(
                halted.contains("checksum"),
                "unexpected halted detail: {halted}"
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // The leader stayed up (no fatal storage_failure) and keeps serving writes
    // on the healthy tail.
    assert_eq!(cluster.runtime("a").storage_failure(&shard(0)), None);
    let after = cluster.write(0, b"still-serving-after-cold-damage").await;
    assert!(after > last_written);
    assert_eq!(cluster.runtime("a").storage_failure(&shard(0)), None);

    cluster.stop().await;
    opened_a.log.close().await.expect("close a");
    opened_b.log.close().await.expect("close b");
}

/// **With another healthy voter in the group, a leader that hits a damaged
/// cold frame hands leadership over so the healthy voter catches up the behind
/// replica.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_cold_frame_transfers_leadership_to_healthy_voter_for_catch_up() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let cfg = small_segment_config();

    let opened_a = cluster
        .runtime("a")
        .open_copy(
            group(0),
            &roots.shard_dir("a"),
            cfg.clone(),
            &roots.roots["a"],
        )
        .await
        .expect("open a");
    let opened_b = cluster
        .runtime("b")
        .open_copy(
            group(0),
            &roots.shard_dir("b"),
            cfg.clone(),
            &roots.roots["b"],
        )
        .await
        .expect("open b");
    cluster
        .runtime("a")
        .initialize(
            &shard(0),
            BTreeSet::from([opened_a.member.clone(), opened_b.member.clone()]),
        )
        .await
        .expect("init two voters");

    let leader = cluster.elected(0).await;
    let leader_broker = leader.broker.to_string();
    let healthy_broker = if leader_broker == "a" { "b" } else { "a" };

    // Write > 4 MiB so both voters seal old segments and evict them from tail
    // cache.
    let payload = Box::leak(vec![b'y'; 256 * 1024].into_boxed_slice());
    let mut last_written = 0;
    for _ in 0..24 {
        last_written = cluster.write(0, payload).await;
    }
    // Wait until the healthy voter has committed everything too.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while cluster
        .runtime(healthy_broker)
        .status(&shard(0))
        .and_then(|s| s.committed)
        < Some(last_written)
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "healthy voter caught up"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Corrupt ONLY the current leader's oldest sealed segment.
    corrupt_oldest_sealed_frame_body(&roots.shard_dir(&leader_broker));

    // Add a third blank replica c. The leader hits its damaged cold frame,
    // reports it without crashing, and transfers leadership to healthy_broker,
    // which catches c up cleanly from its undamaged copy.
    let opened_c = cluster
        .runtime("c")
        .open_copy(
            group(0),
            &roots.shard_dir("c"),
            cfg.clone(),
            &roots.roots["c"],
        )
        .await
        .expect("open c");
    let all_voters = BTreeSet::from([
        opened_a.member.clone(),
        opened_b.member.clone(),
        opened_c.member.clone(),
    ]);
    let target = Target {
        voters: all_voters.clone(),
        version: TargetVersion {
            incarnation: 0,
            counter: 1,
        },
    };
    let term = cluster
        .runtime(&leader_broker)
        .status(&shard(0))
        .expect("leader status")
        .term;
    assert!(
        cluster
            .runtime(&leader_broker)
            .retarget(&shard(0), target.clone(), term)
    );

    // Wait for healthy_broker to take over leadership and feed it the same
    // target so it finishes promoting c.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let new_term = loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "leadership never transferred to {healthy_broker}: old={:?} healthy={:?} damage={:?}",
            cluster.runtime(&leader_broker).status(&shard(0)),
            cluster.runtime(healthy_broker).status(&shard(0)),
            cluster.runtime(&leader_broker).cold_read_damage(&shard(0)),
        );
        assert_eq!(
            cluster.runtime(&leader_broker).storage_failure(&shard(0)),
            None,
            "old leader must not crash on cold damage"
        );
        if let Some(status) = cluster.runtime(healthy_broker).status(&shard(0))
            && status.role == Role::Leader
        {
            break status.term;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(
        cluster
            .runtime(&leader_broker)
            .cold_read_damage(&shard(0))
            .is_some(),
        "old leader recorded the damaged cold frame"
    );
    cluster
        .runtime(healthy_broker)
        .retarget(&shard(0), target, new_term);

    // Replica c catches up from the healthy leader and becomes a voter.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while cluster
        .runtime("c")
        .status(&shard(0))
        .and_then(|s| s.committed)
        < Some(last_written)
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "replica c did not catch up from healthy leader: c={:?}",
            cluster.runtime("c").status(&shard(0)),
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let after = cluster.write(0, b"after-takeover").await;
    assert!(after > last_written);
    assert_eq!(
        cluster.runtime(&leader_broker).storage_failure(&shard(0)),
        None
    );

    cluster.stop().await;
    opened_a.log.close().await.expect("close a");
    opened_b.log.close().await.expect("close b");
    opened_c.log.close().await.expect("close c");
}
