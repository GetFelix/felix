//! A snapshot store opened with a keyring: the stored file and a received
//! one are sealed in chunks, and read back under the same keyring.

use super::*;
use crate::encryption::{Keyring, SegmentKeys};
use crate::log::Index;
use crate::raft_log::{SnapshotId, SnapshotStore, StoredSnapshot};

fn keys() -> SegmentKeys {
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    SegmentKeys::new(
        Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1,
    )
}

/// A snapshot whose data spans several 64 KiB chunks.
fn snapshot(index: u64) -> StoredSnapshot {
    StoredSnapshot {
        last: Some(SnapshotId {
            term: 2,
            index: Index::new(index),
        }),
        meta: Bytes::from_static(b"membership: voters 1 2 3"),
        data: Bytes::from(b"group offsets ".repeat(12_000)),
    }
}

fn file(dir: &TempDir, name: &str) -> Vec<u8> {
    std::fs::read(dir.path().join(name)).expect("read")
}

fn holds(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|w| w == needle)
}

#[tokio::test]
async fn an_installed_snapshot_is_sealed_and_reads_back_under_its_keyring() {
    let dir = tempdir().expect("dir");
    let keys = keys();
    let store = SnapshotStore::open_with(dir.path(), None, Some(keys.clone())).expect("open");
    let sent = snapshot(9);
    assert!(store.install(sent.clone()).await.expect("install"));

    let bytes = file(&dir, "raft-snapshot");
    assert!(bytes.starts_with(b"FXSN"));
    assert!(!holds(&bytes, b"group offsets"));
    assert!(!holds(&bytes, b"membership"));
    assert_eq!(store.current().await.expect("read"), Some(sent.clone()));

    let reopened = SnapshotStore::open_with(dir.path(), None, Some(keys)).expect("open");
    assert_eq!(reopened.covers(), sent.last);
    assert_eq!(reopened.current().await.expect("read"), Some(sent));

    // Without its keyring, or under another one, the store does not open:
    // reading the file as no snapshot would lose the state it holds.
    SnapshotStore::open(dir.path()).expect_err("no keyring");
    SnapshotStore::open_with(dir.path(), None, Some(self::keys())).expect_err("another keyring");
}

#[tokio::test]
async fn a_snapshot_kept_in_the_clear_is_read_and_its_replacement_sealed() {
    let dir = tempdir().expect("dir");
    let plain = SnapshotStore::open(dir.path()).expect("open");
    let first = snapshot(4);
    assert!(plain.install(first.clone()).await.expect("install"));
    drop(plain);

    let keys = keys();
    let store = SnapshotStore::open_with(dir.path(), None, Some(keys)).expect("open");
    assert_eq!(store.current().await.expect("read"), Some(first));
    let second = snapshot(8);
    assert!(store.install(second.clone()).await.expect("install"));
    assert!(file(&dir, "raft-snapshot").starts_with(b"FXSN"));
    assert_eq!(store.current().await.expect("read"), Some(second));
}

#[tokio::test]
async fn a_received_snapshot_is_sealed_as_it_is_written() {
    let dir = tempdir().expect("dir");
    let keys = keys();
    let store = SnapshotStore::open_with(dir.path(), None, Some(keys.clone())).expect("open");
    let sent = snapshot(12);
    let mut staged = store
        .begin_receive(sent.last, sent.meta.clone(), sent.data.len() as u64)
        .await
        .expect("begin");
    for piece in sent.data.chunks(10_000) {
        staged
            .write(Bytes::copy_from_slice(piece))
            .await
            .expect("write");
    }
    staged.finish().await.expect("finish");

    let received = file(&dir, "raft-snapshot.recv");
    assert!(received.starts_with(b"FXSN"));
    assert!(!holds(&received, b"group offsets"));

    let mut data = Vec::new();
    while let Some(chunk) = staged.next_chunk(50_000).await.expect("read") {
        data.extend_from_slice(&chunk);
    }
    assert_eq!(data, sent.data);
    assert!(staged.commit().await.expect("commit"));
    assert_eq!(store.current().await.expect("read"), Some(sent.clone()));
    let reopened = SnapshotStore::open_with(dir.path(), None, Some(keys)).expect("open");
    assert_eq!(reopened.current().await.expect("read"), Some(sent));
}

#[tokio::test]
async fn a_sender_streams_the_plaintext_of_a_sealed_snapshot_and_refuses_a_cut_one() {
    let dir = tempdir().expect("dir");
    let store = SnapshotStore::open_with(dir.path(), None, Some(keys())).expect("open");
    let sent = snapshot(5);
    assert!(store.install(sent.clone()).await.expect("install"));
    let mut reader = store.open_current().await.expect("open").expect("stored");
    assert_eq!(reader.last(), sent.last);
    assert_eq!(reader.meta(), &sent.meta);
    let mut data = Vec::new();
    while let Some(chunk) = reader.next_chunk(4096).await.expect("read") {
        assert!(chunk.len() <= 4096);
        data.extend_from_slice(&chunk);
    }
    assert_eq!(data, sent.data);

    // A changed byte in the last chunk fails the send before it ends.
    let path = dir.path().join("raft-snapshot");
    let mut bytes = std::fs::read(&path).expect("read");
    let last = bytes.len() - 1;
    bytes[last] ^= 0x40;
    std::fs::write(&path, bytes).expect("write");
    let mut damaged = store.open_current().await.expect("open").expect("stored");
    let mut failed = false;
    loop {
        match damaged.next_chunk(1 << 20).await {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => {
                failed = true;
                break;
            }
        }
    }
    assert!(failed);
}

#[tokio::test]
async fn a_sealed_empty_snapshot_sends_and_receives() {
    let dir = tempdir().expect("dir");
    let store = SnapshotStore::open_with(dir.path(), None, Some(keys())).expect("open");
    let empty = StoredSnapshot {
        last: None,
        meta: Bytes::new(),
        data: Bytes::new(),
    };
    let mut staged = store
        .begin_receive(None, Bytes::new(), 0)
        .await
        .expect("begin");
    staged.finish().await.expect("finish");
    assert_eq!(staged.next_chunk(10).await.expect("read"), None);
    assert!(staged.commit().await.expect("commit"));
    assert_eq!(store.current().await.expect("read"), Some(empty));
    let mut reader = store.open_current().await.expect("open").expect("stored");
    assert_eq!(reader.next_chunk(10).await.expect("read"), None);
}

#[tokio::test]
async fn a_snapshot_end_is_read_from_a_sealed_snapshot() {
    fn ends(data: &[u8]) -> Option<crate::raft_log::CarriedEnd> {
        Some(crate::raft_log::CarriedEnd {
            end: u64::from_be_bytes(data.get(..8)?.try_into().ok()?),
            switched: false,
        })
    }
    let sent = StoredSnapshot {
        last: Some(SnapshotId {
            term: 2,
            index: Index::new(9),
        }),
        meta: Bytes::from(vec![7u8; 70_000]),
        data: Bytes::copy_from_slice(&[&30u64.to_be_bytes()[..], b"and the rest"].concat()),
    };
    let end = Some((
        SnapshotId {
            term: 2,
            index: Index::new(9),
        },
        30,
    ));
    let keys = keys();
    let dir = tempdir().expect("dir");
    let store = SnapshotStore::open_with(dir.path(), Some(ends), Some(keys.clone())).expect("open");
    let mut staged = store
        .begin_receive(sent.last, sent.meta.clone(), sent.data.len() as u64)
        .await
        .expect("begin");
    staged.write(sent.data.clone()).await.expect("write");
    staged.finish().await.expect("finish");
    assert_eq!(staged.read().await.expect("read"), sent);
    assert!(staged.commit().await.expect("commit"));
    assert_eq!(store.covered_end(), end);
    let reopened =
        SnapshotStore::open_with(dir.path(), Some(ends), Some(keys.clone())).expect("open");
    assert_eq!(reopened.covered_end(), end);
    assert_eq!(
        crate::raft_log::snapshot::end_in(dir.path(), Some(&keys.current()), Some(ends))
            .expect("end"),
        end
    );
}

#[tokio::test]
async fn a_snapshot_sealed_under_a_retired_key_fails_clearly() {
    let dir = tempdir().expect("dir");
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let (mut stored, mut open) = Keyring::create(b"t", tenant.public_key(), 0).expect("keyring");
    let keys_v1 = SegmentKeys::new(open.clone());
    let store = SnapshotStore::open_with(dir.path(), None, Some(keys_v1)).expect("open");
    assert!(store.install(snapshot(11)).await.expect("install"));
    drop(store);

    // Rotate to key 2 and retire key 1 without rewriting the snapshot.
    stored
        .add_key(&mut open, b"t", tenant.public_key(), 1)
        .expect("add key 2");
    stored.remove_key(&mut open, 1).expect("retire key 1");
    let keys_without_v1 = SegmentKeys::new(open);

    let err = SnapshotStore::open_with(dir.path(), None, Some(keys_without_v1))
        .expect_err("retired key must fail snapshot open");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    assert!(
        err.to_string().contains("key 1"),
        "expected error naming retired key 1, got: {err}"
    );
}
