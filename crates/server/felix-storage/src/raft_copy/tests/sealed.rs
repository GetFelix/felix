//! A Raft copy whose tenant has a key: its log is sealed under the keyring
//! in its directory, and rotations and re-form starts keep that keyring
//! with the records sealed under it.

use super::*;
use crate::disk_log::crash_point;
use crate::encryption::{KEYRING_FILE, Keyring, KeyringSource, Keyrings, TenantKeys};
use crate::raft_log::RaftLog;
use crate::raft_log::tests::writes::append;
use crate::raft_log::tests::{Codec, Types, normal};
use felix_keys::{HybridPrivateKey, KeyId};

type Log = RaftLog<Types, Codec, crate::raft_log::FrameStore>;

const SECRET: &str = "sealed-at-rest";

/// Tenant `t` has one key; no other tenant has any.
struct OneTenant(Arc<HybridPrivateKey>);

impl TenantKeys for OneTenant {
    fn current(&self, tenant: &str) -> Option<Arc<HybridPrivateKey>> {
        (tenant == "t").then(|| Arc::clone(&self.0))
    }

    fn by_id(&self, tenant: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>> {
        (tenant == "t" && id == self.0.public_key().id()).then(|| Arc::clone(&self.0))
    }
}

/// The copy configuration for `tenant`'s shard, with one key for `t`.
fn keyed(tenant: &str) -> LogConfig {
    let key = Arc::new(HybridPrivateKey::generate().expect("key"));
    LogConfig {
        keyrings: Some(Keyrings::new(KeyringSource::new(
            "cluster",
            Arc::new(OneTenant(key)),
        ))),
        tenant: Some(Arc::from(tenant)),
        ..config()
    }
}

async fn open(copies: &CopyRoot, dir: &Path, config: &LogConfig) -> OpenedCopy {
    copies
        .open_copy(SHARD, dir, "t/ns/orders/0", config.clone())
        .await
        .expect("open copy")
}

/// Append `n` entries carrying [`SECRET`] through the copy's Raft log.
async fn write(opened: &OpenedCopy, n: u64) {
    let mut log = Log::on_frames(
        opened.log.clone(),
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    log.mark_with(opened.marks.clone(), LogMarkMode::Exact)
        .expect("marks");
    let entries: Vec<_> = (0..n)
        .map(|index| normal(1, index, &format!("{SECRET}-{index}")))
        .collect();
    append(&mut log, &entries)
        .await
        .expect("append")
        .await
        .expect("flush");
}

/// The payloads of the first `n` entries of the log `store` holds.
async fn read(store: crate::raft_log::FrameStore, n: u64) -> Vec<String> {
    let raft =
        Log::on_frames(store, Codec, crate::raft_log::TailBudget::process()).expect("a Raft log");
    let mut reader = raft.reader();
    let entries = openraft::storage::RaftLogReader::try_get_log_entries(&mut reader, 0..n)
        .await
        .expect("read");
    raft.frame_store().close().await.expect("close");
    entries
        .into_iter()
        .map(|entry| match entry.payload {
            openraft::EntryPayload::Normal(data) => data,
            other => panic!("not a normal entry: {other:?}"),
        })
        .collect()
}

fn expected(n: u64) -> Vec<String> {
    (0..n).map(|index| format!("{SECRET}-{index}")).collect()
}

/// Whether any file under `root` holds `needle` as it is.
fn in_the_clear(root: &Path, needle: &[u8]) -> bool {
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                dirs.push(path);
            } else if std::fs::read(&path)
                .unwrap_or_default()
                .windows(needle.len())
                .any(|window| window == needle)
            {
                return true;
            }
        }
    }
    false
}

fn keyring_id(dir: &Path) -> Option<crate::encryption::KeyringId> {
    Keyring::load(dir)
        .expect("keyring")
        .map(|keyring| keyring.id())
}

#[tokio::test]
async fn a_copy_of_a_tenant_with_a_key_is_sealed_under_its_directory_s_keyring() {
    let root = Root::new();
    let copies = root.open();
    let config = keyed("t");
    let opened = open(&copies, &root.shard_dir(), &config).await;
    assert!(
        crate::run_state::has_encrypted_storage(root.path()).expect("marker"),
        "the root is marked before anything sealed is written"
    );
    write(&opened, 4).await;
    let copy = opened.copy;
    opened.log.close().await.expect("close");

    assert!(keyring_id(&root.shard_dir()).is_some());
    assert!(!in_the_clear(root.path(), SECRET.as_bytes()));

    let again = open(&copies, &root.shard_dir(), &config).await;
    assert_eq!((again.copy, again.rotation.clone()), (copy, None));
    assert_eq!(read(again.log, 4).await, expected(4));
}

#[tokio::test]
async fn a_copy_of_a_tenant_without_a_key_stays_in_the_clear() {
    let root = Root::new();
    let copies = root.open();
    let opened = open(&copies, &root.shard_dir(), &keyed("u")).await;
    write(&opened, 2).await;
    opened.log.close().await.expect("close");

    assert_eq!(keyring_id(&root.shard_dir()), None);
    assert!(in_the_clear(root.path(), SECRET.as_bytes()));
    assert!(!crate::run_state::has_encrypted_storage(root.path()).expect("marker"));
}

/// A rotation moves the sealed records aside with their keyring, and the
/// new copy keeps the same keyring, so a re-form can bring the kept records
/// back into it.
#[tokio::test]
async fn a_rotation_carries_the_keyring_and_the_kept_copy_still_opens() {
    let root = Root::new();
    let dir = root.shard_dir();
    let config = keyed("t");
    {
        let copies = root.open();
        let opened = open(&copies, &dir, &config).await;
        write(&opened, 3).await;
        opened.log.close().await.expect("close");
    }
    let keyring = keyring_id(&dir).expect("a keyring");
    std::fs::remove_file(root.path().join(super::super::marks::FILE_NAME)).expect("lose marks");
    root.forget_witness();

    let copies = root.open();
    let rotated = open(&copies, &dir, &config).await;
    let kept = rotated
        .rotation
        .clone()
        .and_then(|rotation| rotation.kept)
        .expect("a kept copy");
    rotated.log.close().await.expect("close");
    assert_eq!(keyring_id(&dir), Some(keyring));
    assert_eq!(keyring_id(&kept), Some(keyring));

    let kept_config = config.keyed_in(&kept).expect("keys");
    let store = crate::raft_log::FrameStore::open(
        &kept,
        "kept",
        crate::raft_log::FrameStoreConfig::from(&kept_config),
    )
    .expect("open the kept log");
    assert_eq!(read(store, 3).await, expected(3));
}

/// A rotation stopped at any step, the move aside included, leaves the next
/// open with the keyring the old copy was sealed under.
#[tokio::test]
async fn a_rotation_stopped_at_any_step_keeps_the_keyring() {
    let mut stop = 0;
    loop {
        let root = Root::new();
        let dir = root.shard_dir();
        let config = keyed("t");
        {
            let copies = root.open();
            let opened = open(&copies, &dir, &config).await;
            write(&opened, 2).await;
            opened.log.close().await.expect("close");
            // Marks for another copy, so the next open rotates.
            copies
                .mark_log()
                .fresh(Arc::from(SHARD), 0xdead)
                .await
                .expect("marks");
        }
        let keyring = keyring_id(&dir).expect("a keyring");

        let copies = root.open();
        let parent = dir.parent().expect("parent").to_path_buf();
        crash_point::watch_under(&parent, Some(stop));
        let stopped = copies
            .open_copy(SHARD, &dir, "t/ns/orders/0", config.clone())
            .await;
        let steps = crash_point::unwatch(&parent);
        drop(copies);
        let finished = match stopped {
            Ok(opened) => {
                opened.log.close().await.expect("close");
                true
            }
            Err(_) => false,
        };

        let copies = root.open();
        let reopened = open(&copies, &dir, &config).await;
        reopened.log.close().await.expect("close");
        assert_eq!(keyring_id(&dir), Some(keyring), "stop {stop}");
        for kept in kept_copies(&dir).expect("kept") {
            assert_eq!(keyring_id(&kept.path), Some(keyring), "stop {stop}");
        }
        if finished {
            assert!(stop >= steps, "stop {stop} of {steps}");
            break;
        }
        stop += 1;
    }
}

/// A directory that held nothing but its copy file and keyring rotates in
/// place, with no kept copy, and keeps the keyring.
#[tokio::test]
async fn a_keyring_alone_is_not_a_copy_to_keep() {
    let root = Root::new();
    let dir = root.shard_dir();
    let config = keyed("t");
    {
        let copies = root.open();
        open(&copies, &dir, &config)
            .await
            .log
            .close()
            .await
            .expect("close");
        copies
            .mark_log()
            .fresh(Arc::from(SHARD), 0xdead)
            .await
            .expect("marks");
    }
    let keyring = keyring_id(&dir).expect("a keyring");
    // What the open leaves beside the keyring: an empty segment and its
    // index, which hold no record.
    for entry in std::fs::read_dir(&dir).expect("dir") {
        let path = entry.expect("entry").path();
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name != KEYRING_FILE && name != super::super::copy_file::FILE_NAME {
            std::fs::remove_file(&path).expect("remove");
        }
    }

    let copies = root.open();
    let rotated = open(&copies, &dir, &config).await;
    let rotation = rotated.rotation.clone().expect("rotated");
    assert_eq!(rotation.kept, None);
    rotated.log.close().await.expect("close");
    assert_eq!(keyring_id(&dir), Some(keyring));
}

/// A frame log copied to another directory brings its keyring, so it opens
/// there.
#[tokio::test]
async fn a_frame_log_copy_carries_the_keyring() {
    let root = Root::new();
    let config = keyed("t");
    let copies = root.open();
    let opened = open(&copies, &root.shard_dir(), &config).await;
    write(&opened, 2).await;
    let closed = crate::raft_log::frame_copy::ClosedFrameLog::close(opened.log)
        .await
        .expect("close");
    let dest = root.path().join("copied");
    crate::raft_log::frame_copy::copy_frame_log(
        &closed,
        &dest,
        config.keyrings.as_ref().map(|keyrings| &*keyrings.0),
        &|| Ok(()),
    )
    .expect("copy");
    assert_eq!(keyring_id(&dest), keyring_id(&root.shard_dir()));
    let store = crate::raft_log::FrameStore::open(
        &dest,
        "copied",
        crate::raft_log::FrameStoreConfig::from(&config.keyed_in(&dest).expect("keys")),
    )
    .expect("open the copy");
    assert_eq!(read(store, 2).await, expected(2));
}

/// A re-form start that copies a kept copy's records in gives a copy with
/// no keyring the kept one's, and refuses a kept copy under another.
#[test]
fn a_start_from_a_kept_copy_takes_its_keyring_or_refuses_another() {
    let config = keyed("t");
    let kept = tempfile::tempdir().expect("kept");
    let dir = tempfile::tempdir().expect("dir");
    config
        .keyed_in(kept.path())
        .expect("the kept copy's keyring");
    let theirs = keyring_id(kept.path()).expect("a keyring");

    super::super::start::carry_keyring(kept.path(), dir.path()).expect("carry");
    assert_eq!(keyring_id(dir.path()), Some(theirs));
    super::super::start::carry_keyring(kept.path(), dir.path()).expect("again");

    let other = tempfile::tempdir().expect("other");
    config.keyed_in(other.path()).expect("another keyring");
    let refused =
        super::super::start::carry_keyring(other.path(), dir.path()).expect_err("another keyring");
    assert!(refused.to_string().contains("another keyring"), "{refused}");

    // A kept copy in the clear leaves the copy's own keyring.
    let plain = tempfile::tempdir().expect("plain");
    super::super::start::carry_keyring(plain.path(), dir.path()).expect("nothing to carry");
    assert_eq!(keyring_id(dir.path()), Some(theirs));
}

/// A base pulled for a sealed tenant is staged and adopted under the copy's
/// keyring: nothing of it is in the clear, and the copy reopens.
#[tokio::test]
async fn a_pulled_base_for_a_sealed_tenant_is_adopted_sealed() {
    use crate::raft_copy::epoch_file::{self, EpochBase, EpochFile, EpochLogId};
    use crate::raft_copy::staging::{STAGING_DIR, Staging};
    use crate::raft_log::{CarriedEnd, FrameStoreConfig};

    let root = Root::new();
    let dir = root.shard_dir();
    let config = keyed("t");
    let copies = root.open();
    open(&copies, &dir, &config)
        .await
        .log
        .close()
        .await
        .expect("close");
    let last = EpochLogId {
        index: 4,
        epoch: 0,
        term: 1,
    };
    epoch_file::store(
        &dir,
        &EpochFile {
            incarnation: 1,
            bases: vec![EpochBase {
                base_last: Some(last),
                first_index: 8,
                first_offset: None,
                lost_end: None,
            }],
        },
    )
    .expect("epoch");
    let entries: Vec<_> = (0..=4)
        .map(|index| normal(1, index, &format!("{SECRET}-{index}")))
        .collect();
    let at = CarriedEnd {
        end: 0,
        switched: false,
    };

    // A staging log in the clear is refused before anything is written.
    let clear = FrameStoreConfig::from(&LogConfig {
        keyrings: None,
        ..config.clone()
    });
    let refused = Staging::<crate::raft_log::FrameStore>::begin(&dir, 0, at, &clear)
        .await
        .err()
        .expect("refused");
    assert!(refused.to_string().contains("keyring"), "{refused}");
    assert!(!dir.join(STAGING_DIR).exists());

    let sealed = FrameStoreConfig::from(&config.keyed_in(&dir).expect("keys"));
    let mut staging = Staging::<crate::raft_log::FrameStore>::begin(&dir, 0, at, &sealed)
        .await
        .expect("begin");
    staging
        .append::<Types, Codec>(&Codec, &entries, at, 5)
        .await
        .expect("append");
    staging.finish(last).await.expect("finish");

    let adopted = open(&copies, &dir, &config).await;
    assert_eq!(
        crate::log::AppendOnlyLog::tail_offset(&adopted.log)
            .await
            .expect("tail"),
        5
    );
    adopted.log.close().await.expect("close");
    assert!(!dir.join(STAGING_DIR).exists());
    assert!(!in_the_clear(root.path(), SECRET.as_bytes()));
    let again = open(&copies, &dir, &config).await;
    again.log.close().await.expect("reopens");
}

/// Staged segments in the clear are never moved into a sealed copy, even
/// when the staging log was made without the check.
#[test]
fn adoption_refuses_a_staged_segment_the_copy_s_keyring_does_not_cover() {
    let config = keyed("t");
    let dir = tempfile::tempdir().expect("dir");
    config.keyed_in(dir.path()).expect("keyring");
    let staging = super::super::staging::staging_dir(dir.path());
    std::fs::create_dir_all(&staging).expect("staging");
    let header = crate::segment::frame::FrameSegmentHeader {
        base_offset: 0,
        first_index: Index::new(0),
        created_at_micros: 0,
        switched: false,
        seal: None,
    };
    std::fs::write(staging.join("0.frames"), header.encode()).expect("plain segment");
    let err = super::super::start::staged_matches_keyring(dir.path()).expect_err("refused");
    assert!(err.to_string().contains("in the clear"), "{err}");
    assert!(!staging.exists(), "the staging log is dropped");
}

/// A restore that makes a copy's keyring marks the root first.
#[tokio::test]
async fn a_restore_that_makes_a_keyring_marks_the_root() {
    let root = Root::new();
    let dir = root.shard_dir();
    let config = keyed("t");
    {
        let copies = root.open();
        let opened = copies
            .open_copy(SHARD, &dir, "t/ns/orders/0", keyed("u"))
            .await
            .expect("open");
        opened.log.close().await.expect("close");
    }
    assert_eq!(keyring_id(&dir), None);
    assert!(!crate::run_state::has_encrypted_storage(root.path()).expect("marker"));

    // The copy has no records past the point, so the restore only opens it.
    let _ =
        crate::raft_copy::restore_copy(root.path(), &dir, "t/ns/orders/0", 0, None, config, None)
            .await;
    assert!(keyring_id(&dir).is_some());
    assert!(crate::run_state::has_encrypted_storage(root.path()).expect("marker"));
}

/// A tenant that reads unknown once, then encrypts.
struct FlipsAfterOneRead(Arc<HybridPrivateKey>, std::sync::atomic::AtomicBool);

impl TenantKeys for FlipsAfterOneRead {
    fn status(&self, _: &str) -> crate::encryption::TenantStatus {
        if self.1.swap(true, std::sync::atomic::Ordering::SeqCst) {
            crate::encryption::TenantStatus::Encrypts(Arc::clone(&self.0))
        } else {
            crate::encryption::TenantStatus::Unknown
        }
    }

    fn current(&self, _: &str) -> Option<Arc<HybridPrivateKey>> {
        Some(Arc::clone(&self.0))
    }

    fn by_id(&self, _: &str, _: KeyId) -> Option<Arc<HybridPrivateKey>> {
        Some(Arc::clone(&self.0))
    }
}

/// A tenant turning from unknown to encrypting during a restore never gets
/// a keyring before the root's marker.
#[tokio::test]
async fn a_restore_reads_the_tenant_status_once() {
    let root = Root::new();
    let dir = root.shard_dir();
    let key = Arc::new(HybridPrivateKey::generate().expect("key"));
    let config = LogConfig {
        keyrings: Some(Keyrings::new(KeyringSource::new(
            "cluster",
            Arc::new(FlipsAfterOneRead(key, false.into())),
        ))),
        tenant: Some(Arc::from("t")),
        ..config()
    };
    let _ =
        crate::raft_copy::restore_copy(root.path(), &dir, "t/ns/orders/0", 0, None, config, None)
            .await;
    assert!(
        keyring_id(&dir).is_none()
            || crate::run_state::has_encrypted_storage(root.path()).expect("marker"),
        "a keyring before the marker"
    );
}

/// A staged segment whose header does not decode is refused, not skipped.
#[test]
fn adoption_refuses_a_staged_segment_with_an_undecodable_header() {
    let config = keyed("t");
    let dir = tempfile::tempdir().expect("dir");
    config.keyed_in(dir.path()).expect("keyring");
    let staging = super::super::staging::staging_dir(dir.path());
    std::fs::create_dir_all(&staging).expect("staging");
    std::fs::write(staging.join("0.frames"), b"garbage").expect("segment");
    let err = super::super::start::staged_matches_keyring(dir.path()).expect_err("refused");
    assert!(err.to_string().contains("header"), "{err}");
    assert!(!staging.exists(), "the staging log is dropped");
}

/// A tenant turning from unknown to encrypting while a copy opens gets no
/// keyring before the root's marker.
#[tokio::test]
async fn an_open_reads_the_tenant_status_once() {
    let root = Root::new();
    let dir = root.shard_dir();
    let key = Arc::new(HybridPrivateKey::generate().expect("key"));
    let config = LogConfig {
        keyrings: Some(Keyrings::new(KeyringSource::new(
            "cluster",
            Arc::new(FlipsAfterOneRead(key, false.into())),
        ))),
        tenant: Some(Arc::from("t")),
        ..config()
    };
    let copies = root.open();
    let _ = copies.open_copy(SHARD, &dir, "t/ns/orders/0", config).await;
    assert!(
        keyring_id(&dir).is_none()
            || crate::run_state::has_encrypted_storage(root.path()).expect("marker"),
        "a keyring before the marker"
    );
}

/// **A sealed copy is never reported as restorable by a check that holds no
/// key**, which a restore with none refuses too. With its keys it is checked
/// like any other.
#[tokio::test]
async fn a_sealed_copy_checked_without_its_key_is_refused() {
    let root = Root::new();
    let dir = root.shard_dir();
    let config = keyed("t");
    {
        let copies = root.open();
        let opened = open(&copies, &dir, &config).await;
        write(&opened, 6).await;
        opened.log.close().await.expect("close");
    }
    let check = |config: &LogConfig, point| {
        crate::raft_copy::check_copy(&dir, "t/ns/orders/0", point, Some(1), config, None)
    };
    let plain = LogConfig {
        keyrings: None,
        ..config.clone()
    };
    let err = check(&plain, 4).expect_err("no key");
    assert!(matches!(err, crate::StorageError::Unsupported(_)), "{err}");
    assert!(err.to_string().contains("#4039"), "{err}");
    crate::raft_copy::restore_copy(root.path(), &dir, "t/ns/orders/0", 4, Some(1), plain, None)
        .await
        .expect_err("a restore without the key");

    let keyed = config.keyed_in(&dir).expect("the copy's keys");
    check(&keyed, 4).expect("a sound copy");
    check(&keyed, 60).expect_err("past the end");
    crate::raft_copy::restore_copy(root.path(), &dir, "t/ns/orders/0", 4, Some(1), config, None)
        .await
        .expect("a sound copy is cut");
}
