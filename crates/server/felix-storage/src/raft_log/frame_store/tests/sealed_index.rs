//! The indexes of sealed segments are loaded by the reads that need them
//! and held in one bounded cache for every log.

use super::*;
use crate::log::{AppendOnlyLog, SealedFileCache};
use crate::raft_log::frame_log::segment_firsts;

/// Segments of about thirty entries, with an index entry for each, so a read
/// from the middle of one needs its index.
fn open_sharing(dir: &Path, cache: &SealedFileCache) -> FrameStore {
    let mut config = frame_config(FsyncMode::OnCommit);
    config.frames.segment_bytes = 2000;
    config.sealed_cache = cache.clone();
    let store = FrameStore::open(dir, "t/ns/raft/0", config).expect("open");
    store.set_ceiling_wait_for_tests(BOUND);
    store
}

/// A synced log of `entries` one-record entries, reopened with nothing of
/// it cached.
async fn reopened(dir: &Path, cache: &SealedFileCache, entries: u64) -> FrameStore {
    let store = open_sharing(dir, cache);
    for first in (0..entries).step_by(10) {
        put(&store, first, 10).await;
        // Finishes a pending seal, past which a segment would grow.
        store.sync().await.expect("sync");
    }
    store.close().await.expect("close");
    assert_eq!(cache.0.len(), 0, "a closed log left indexes cached");
    drop(store);
    let store = open_sharing(dir, cache);
    assert_eq!(cache.0.len(), 0, "an open cached an index");
    store
}

fn segments(store: &FrameStore) -> Vec<Index> {
    segment_firsts(store.dir()).expect("segments")
}

/// An index in the middle of each sealed segment, oldest first.
fn middles(store: &FrameStore) -> Vec<Index> {
    segments(store)
        .windows(2)
        .map(|pair| Index::new((pair[0].get() + pair[1].get()) / 2))
        .collect()
}

/// The indexes a page read of a few entries from `from` returns.
async fn page(store: &FrameStore, from: Index) -> Result<Vec<u64>> {
    let read = RaftStore::read_entries(store, from, 4).await?;
    Ok(read.into_iter().map(|(index, _)| index.get()).collect())
}

fn index_file(store: &FrameStore, first: Index) -> PathBuf {
    store.dir().join(format!("{first:020}.fidx"))
}

/// Start a page read at `from`, stopped once it has found the index missing.
async fn stopped_cold(
    store: &FrameStore,
    from: Index,
) -> tokio::task::JoinHandle<Result<Vec<u64>>> {
    let before = store.seal_reached(SealStep::IndexCold);
    store.hold_seal(SealStep::IndexCold);
    let read = tokio::spawn({
        let store = store.clone();
        async move { page(&store, from).await }
    });
    assert!(
        until(|| store.seal_reached(SealStep::IndexCold) > before).await,
        "the read never found the index missing"
    );
    read
}

async fn finished<T>(read: tokio::task::JoinHandle<T>) -> T {
    tokio::time::timeout(BOUND, read)
        .await
        .expect("finished")
        .expect("task")
}

/// **The bound holds over every log that shares the cache**, however many
/// segments they retain, and an index evicted and loaded again reads the
/// same entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_bound_holds_across_logs_and_an_evicted_index_reads_the_same() {
    let cache = SealedFileCache::new(3);
    let dirs: Vec<_> = (0..4).map(|_| tempdir().expect("dir")).collect();
    let mut stores = Vec::new();
    for dir in &dirs {
        stores.push(reopened(dir.path(), &SealedFileCache::new(1), 300).await);
    }
    for store in &mut stores {
        store.close().await.expect("close");
    }
    let stores: Vec<_> = dirs
        .iter()
        .map(|dir| open_sharing(dir.path(), &cache))
        .collect();
    assert_eq!(cache.0.len(), 0, "an open cached an index");
    let sealed = middles(&stores[0]).len();
    assert!(sealed > 4, "{sealed} sealed segments");

    let mut first_pass = None;
    for pass in 0..2 {
        let mut read = Vec::new();
        for store in &stores {
            for from in middles(store) {
                let entries = page(store, from).await.expect("read");
                assert_eq!(entries[0], from.get());
                read.push(entries);
                assert!(cache.0.len() <= 3, "{} cached", cache.0.len());
            }
        }
        assert_eq!(cache.0.len(), 3);
        // Every segment is another's victim by the time it is read again.
        assert_eq!(cache.0.loads(), (pass + 1) * (4 * sealed) as u64);
        assert_eq!(first_pass.get_or_insert(read.clone()), &read);
    }
}

/// **A read across more segments than the cache holds still ends**, and
/// returns every record once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_across_more_segments_than_the_cache_holds_returns_every_record() {
    let dir = tempdir().expect("dir");
    let cache = SealedFileCache::new(1);
    let store = reopened(dir.path(), &cache, 300).await;
    let read = AppendOnlyLog::read_range(
        &store,
        ReadRange {
            start: 7,
            max_bytes: usize::MAX,
        },
    )
    .await
    .expect("read");
    let offsets: Vec<u64> = read.records.iter().map(|record| record.offset).collect();
    assert_eq!(offsets, (7..300).collect::<Vec<_>>());
    assert_eq!(cache.0.len(), 1);
}

/// **Appends, rolls, reads at the tail and lookups load no index.** Only a
/// page read from inside a cold segment does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn appends_tail_reads_and_lookups_load_nothing() {
    let dir = tempdir().expect("dir");
    let cache = SealedFileCache::new(1);
    let store = reopened(dir.path(), &cache, 300).await;
    for first in (300..400).step_by(10) {
        put(&store, first, 10).await;
        assert_eq!(
            page(&store, Index::new(first + 9)).await.expect("tail"),
            vec![first + 9]
        );
    }
    store.sync().await.expect("sync");
    for index in 0..400 {
        let index = Index::new(index);
        assert_eq!(
            store.end_offset_of(index).expect("end"),
            Some(index.get() + 1)
        );
        assert_eq!(store.index_at_offset(index.get()).expect("index"), index);
        assert_eq!(store.switched_after(index).expect("rule"), Some(false));
    }
    store
        .retention_cut(Retention {
            bytes: Some(1),
            age: Some(Duration::ZERO),
        })
        .await
        .expect("retention");
    assert_eq!(cache.0.loads(), 0);

    page(&store, middles(&store)[1]).await.expect("cold read");
    assert_eq!(cache.0.loads(), 1);
}

/// **The segment a roll just sealed is read from the index its writer
/// kept**, while its seal is pending and after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_segment_just_sealed_needs_no_load() {
    let dir = tempdir().expect("dir");
    let cache = SealedFileCache::new(4);
    let store = open_sharing(dir.path(), &cache);
    store.hold_fsyncs();
    let mut next = 0;
    while store.sealing().is_none() {
        put(&store, next, 1).await;
        next += 1;
    }
    let pending = page(&store, Index::new(next / 2)).await;
    let cached = cache.0.len();
    store.release_fsyncs();
    assert_eq!(pending.expect("read")[0], next / 2);
    assert_eq!(cached, 0, "a pending segment's index is its writer's");
    store.sync().await.expect("sync");
    assert!(until(|| store.sealing().is_none()).await);
    assert_eq!(cache.0.len(), 1);
    assert_eq!(
        page(&store, Index::new(next / 2)).await.expect("read")[0],
        next / 2
    );
    assert_eq!(cache.0.loads(), 0);
}

/// **An index file that is missing, cut short, of another segment or
/// garbage is rebuilt from the frames**, and the file is put back as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_index_is_rebuilt_when_it_is_loaded_again() {
    let dir = tempdir().expect("dir");
    let cache = SealedFileCache::new(1);
    let store = reopened(dir.path(), &cache, 300).await;
    let first = segments(&store)[1];
    let from = middles(&store)[1];
    let elsewhere = middles(&store)[3];
    let file = index_file(&store, first);
    let sound = std::fs::read(&file).expect("index");
    let expected = page(&store, from).await.expect("read");
    let other = std::fs::read(index_file(&store, segments(&store)[2])).expect("other");
    let short = sound[..sound.len() - 3 * 24].to_vec();
    let mut rotted = sound.clone();
    let last = rotted.len() - 24;
    rotted[last..].fill(0xff);
    for stale in [None, Some(short), Some(other), Some(rotted)] {
        // Push it out of the cache of one.
        page(&store, elsewhere).await.expect("read");
        match &stale {
            None => std::fs::remove_file(&file).expect("remove"),
            Some(bytes) => std::fs::write(&file, bytes).expect("write"),
        }
        let loads = cache.0.loads();
        assert_eq!(page(&store, from).await.expect("read"), expected);
        assert_eq!(cache.0.loads(), loads + 1);
        assert_eq!(std::fs::read(&file).expect("index"), sound);
    }
}

/// **Damage near a segment's end fails the reads that reach it**, and the
/// entries before it are still served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_damaged_tail_fails_only_the_reads_that_reach_it() {
    let dir = tempdir().expect("dir");
    let store = reopened(dir.path(), &SealedFileCache::new(1), 300).await;
    let firsts = segments(&store);
    let path = store.dir().join(format!("{:020}.frames", firsts[1]));
    let mut bytes = std::fs::read(&path).expect("segment");
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&path, bytes).expect("write");
    let from = middles(&store)[1];
    assert_eq!(page(&store, from).await.expect("read")[0], from.get());
    let damaged = Index::new(firsts[2].get() - 1);
    let err = page(&store, damaged).await.expect_err("damaged");
    assert!(matches!(err, StorageError::Corruption(_)), "{err}");

    // Without the file there is nothing to go by but the frames.
    std::fs::remove_file(index_file(&store, firsts[1])).expect("remove");
    page(&store, middles(&store)[3]).await.expect("evict");
    let err = page(&store, from).await.expect_err("damaged");
    assert!(matches!(err, StorageError::Corruption(_)), "{err}");
}

/// **A lookup that finds the index file missing or short has it repaired**,
/// so the next ones do not walk the segment too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lookup_has_an_unusable_index_repaired() {
    for short in [false, true] {
        let dir = tempdir().expect("dir");
        let cache = SealedFileCache::new(4);
        let store = reopened(dir.path(), &cache, 300).await;
        let from = middles(&store)[1];
        let file = index_file(&store, segments(&store)[1]);
        let sound = std::fs::read(&file).expect("index");
        if short {
            std::fs::write(&file, &sound[..sound.len() - 24]).expect("write");
        } else {
            std::fs::remove_file(&file).expect("remove");
        }
        for _ in 0..3 {
            assert_eq!(
                store.end_offset_of(from).expect("lookup"),
                Some(from.get() + 1)
            );
        }
        let repaired = || std::fs::read(&file).is_ok_and(|bytes| bytes == sound);
        assert!(until(repaired).await, "not repaired, short {short}");
        assert_eq!(cache.0.loads(), 1);
    }
}

/// **Many readers of one cold segment load its index once.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readers_of_one_cold_segment_load_it_once() {
    let dir = tempdir().expect("dir");
    let cache = SealedFileCache::new(4);
    let store = reopened(dir.path(), &cache, 300).await;
    let from = middles(&store)[1];
    store.hold_seal(SealStep::IndexCold);
    let reads: Vec<_> = (0..8)
        .map(|_| {
            let store = store.clone();
            tokio::spawn(async move { page(&store, from).await })
        })
        .collect();
    let all_cold = until(|| store.seal_reached(SealStep::IndexCold) == 8).await;
    store.release_seals();
    assert!(all_cold, "a read did not find the index missing");
    for read in reads {
        assert_eq!(finished(read).await.expect("read")[0], from.get());
    }
    assert_eq!(cache.0.loads(), 1);
}

/// **A load holds up nothing else.** Appends, a roll with its seal, and
/// reads at the tail finish while one is stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_and_tail_reads_finish_while_a_load_is_stopped() {
    let dir = tempdir().expect("dir");
    let store = reopened(dir.path(), &SealedFileCache::new(1), 300).await;
    let from = middles(&store)[1];
    let cold = stopped_cold(&store, from).await;
    let seals = store.seals();
    let writes = tokio::spawn({
        let store = store.clone();
        async move {
            for first in (300..400).step_by(10) {
                put(&store, first, 10).await;
            }
            store.sync().await.expect("sync");
            page(&store, Index::new(399)).await
        }
    });
    let written = tokio::time::timeout(BOUND, writes).await;
    let rolled = store.seals() > seals;
    store.release_seals();
    let tail = written
        .expect("a write waited for a load")
        .expect("task")
        .expect("tail read");
    assert_eq!(tail, vec![399]);
    assert!(rolled);
    assert_eq!(finished(cold).await.expect("read")[0], from.get());
}

/// **A purge under a cold read**: the read finds its entries gone, the
/// removed segment's index is neither cached nor written back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_purge_under_a_cold_read_leaves_nothing_of_the_segment() {
    let dir = tempdir().expect("dir");
    let cache = SealedFileCache::new(4);
    let store = reopened(dir.path(), &cache, 300).await;
    let firsts = segments(&store);
    let gone = index_file(&store, firsts[1]);
    // Missing, so a load would rebuild it and write it back.
    std::fs::remove_file(&gone).expect("remove");
    let cold = stopped_cold(&store, middles(&store)[1]).await;
    RaftStore::save_committed(&store, Index::new(299), 1)
        .await
        .expect("commit");
    store.trim_before(firsts[3]).await.expect("purge");
    store.release_seals();
    // The first entry left: a page starts there when asked for one below.
    assert_eq!(finished(cold).await.expect("read")[0], firsts[3].get());
    assert!(!gone.exists(), "a load wrote back a purged segment's index");
    assert_eq!(cache.0.len(), 0);
}

/// **A cut under a cold read**: the cut segment is written again with other
/// entries, and no read finds them through the index of the old ones.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_under_a_cold_read_is_never_read_through_the_old_index() {
    let dir = tempdir().expect("dir");
    let cache = SealedFileCache::new(8);
    let store = reopened(dir.path(), &cache, 300).await;
    let firsts = segments(&store);
    let from = middles(&store)[2];
    let warm = middles(&store)[3];
    page(&store, warm).await.expect("read");
    let cold = stopped_cold(&store, from).await;
    let cut = Index::new(firsts[2].get() + 2);
    RaftStore::truncate(&store, cut).await.expect("cut");
    assert_eq!(cache.0.len(), 0, "a cut left an index cached");
    // Entries of another size, so the old positions fall inside frames.
    let mut at = cut.get();
    while at < 300 {
        put_sized(&store, at, 37).await;
        at += 1;
    }
    store.sync().await.expect("sync");
    store.release_seals();
    assert_eq!(finished(cold).await.expect("read")[0], from.get());
    for index in cut.get()..300 {
        let read = RaftStore::read_entries(&store, Index::new(index), 1)
            .await
            .expect("read");
        assert_eq!(read[0].0, Index::new(index));
        assert_eq!(read[0].1.payload.len(), 37, "entry {index}");
    }
    store.close().await.expect("close");
    drop(store);
    let store = open_sharing(dir.path(), &cache);
    assert_eq!(store.tail_index_now(), Index::new(300));
}

/// The last few entries of one segment, then into the middle of the next,
/// whose index is cold: a read from here stops with a part of its page read.
async fn half_a_page(store: &FrameStore) -> (Index, tokio::task::JoinHandle<Vec<(u64, usize)>>) {
    let firsts = segments(store);
    let from = Index::new(firsts[2].get() - 4);
    let before = store.seal_reached(SealStep::IndexCold);
    page(store, middles(store)[1]).await.expect("warm");
    let warmed = store.seal_reached(SealStep::IndexCold);
    assert_eq!(warmed, before + 1);
    store.hold_seal(SealStep::IndexCold);
    let read = tokio::spawn({
        let store = store.clone();
        async move {
            let read = RaftStore::read_entries(&store, from, 1 << 20)
                .await
                .expect("read");
            read.iter()
                .map(|(index, record)| (index.get(), record.payload.len()))
                .collect()
        }
    });
    assert!(
        until(|| store.seal_reached(SealStep::IndexCold) > warmed).await,
        "the read never went cold"
    );
    (from, read)
}

/// **A page half read when its entries are cut starts over**, so it never
/// joins entries from both sides of the cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_half_read_at_a_cut_starts_over() {
    let dir = tempdir().expect("dir");
    let store = reopened(dir.path(), &SealedFileCache::new(8), 300).await;
    let (from, read) = half_a_page(&store).await;
    let cut = from.next();
    RaftStore::truncate(&store, cut).await.expect("cut");
    for at in cut.get()..300 {
        put_sized(&store, at, 37).await;
    }
    store.sync().await.expect("sync");
    store.release_seals();
    let read = finished(read).await;
    assert_eq!(read[0].0, from.get());
    assert!(read.len() > 8, "{} entries", read.len());
    for (at, (index, size)) in read.iter().enumerate() {
        assert_eq!(*index, from.get() + at as u64);
        assert_eq!(*size == 37, *index >= cut.get(), "entry {index}");
    }
}

/// **A page half read when its entries are purged starts over** at the
/// oldest entry left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_half_read_at_a_purge_starts_over() {
    let dir = tempdir().expect("dir");
    let store = reopened(dir.path(), &SealedFileCache::new(8), 300).await;
    let firsts = segments(&store);
    let (_, read) = half_a_page(&store).await;
    RaftStore::save_committed(&store, Index::new(299), 1)
        .await
        .expect("commit");
    store.trim_before(firsts[4]).await.expect("purge");
    store.release_seals();
    let read: Vec<u64> = finished(read).await.iter().map(|(at, _)| *at).collect();
    assert_eq!(read, (firsts[4].get()..300).collect::<Vec<_>>());
}

/// **A read stopped cold when its log closes ends with `Closed`**, also when
/// the directory is gone by the time it loads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cold_read_ends_when_its_log_closes_and_its_directory_goes() {
    let parent = tempdir().expect("dir");
    let dir = parent.path().join("log");
    std::fs::create_dir(&dir).expect("dir");
    let store = reopened(&dir, &SealedFileCache::new(4), 300).await;
    let cold = stopped_cold(&store, middles(&store)[1]).await;
    store.close().await.expect("close");
    std::fs::remove_dir_all(&dir).expect("remove");
    store.release_seals();
    let err = finished(cold).await.expect_err("closed");
    assert!(matches!(err, StorageError::Closed(_)), "{err}");
}

/// **A poisoned or closed log's index files are left alone**: the
/// directory may be another log's by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_load_that_outlives_the_log_writes_nothing() {
    for poison in [true, false] {
        let dir = tempdir().expect("dir");
        let cache = SealedFileCache::new(4);
        let store = reopened(dir.path(), &cache, 300).await;
        let missing = index_file(&store, segments(&store)[1]);
        std::fs::remove_file(&missing).expect("remove");
        let cold = stopped_cold(&store, middles(&store)[1]).await;
        if poison {
            RaftStore::poison(&store, "a test".into());
        } else {
            store.close().await.expect("close");
        }
        store.release_seals();
        let _ = finished(cold).await;
        assert!(!missing.exists(), "written after poison {poison}");
        assert_eq!(cache.0.len(), usize::from(poison));
    }
}

/// **An encrypted log's segments load their indexes the same way**, and a
/// stale one is rebuilt from frames read under the log's keyring.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_encrypted_segment_is_read_through_a_loaded_and_a_rebuilt_index() {
    let dir = tempdir().expect("dir");
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let keys = crate::raft_log::frame_log::SegmentKeys::new(
        crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1,
    );
    let cache = SealedFileCache::new(1);
    let open = || {
        let mut config = frame_config(FsyncMode::OnCommit);
        config.frames.segment_bytes = 2000;
        config.frames.keys = Some(keys.clone());
        config.sealed_cache = cache.clone();
        FrameStore::open(dir.path(), "t/ns/raft/0", config).expect("open")
    };
    let store = open();
    for first in (0..300).step_by(10) {
        put(&store, first, 10).await;
        store.sync().await.expect("sync");
    }
    store.close().await.expect("close");
    drop(store);
    let store = open();
    assert_eq!(cache.0.len(), 0);
    let middles = middles(&store);
    assert!(
        middles.len() > 1,
        "the last read pushes the first index out"
    );
    for from in &middles {
        assert_eq!(page(&store, *from).await.expect("read")[0], from.get());
    }
    assert_eq!(cache.0.loads(), middles.len() as u64);

    let file = index_file(&store, segments(&store)[0]);
    let sound = std::fs::read(&file).expect("index");
    std::fs::write(&file, &sound[..sound.len() - 3 * 24]).expect("write");
    assert_eq!(
        page(&store, middles[0]).await.expect("read")[0],
        middles[0].get()
    );
    assert!(
        std::fs::read(&file).expect("index") == sound,
        "the index was not put back"
    );
}

/// **An index file with a zeroed middle entry is treated as stale** on cold
/// load, lookup repair, and reopen, and is rewritten on disk (#4038).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_zeroed_middle_index_entry_is_repaired_on_load_lookup_and_reopen() {
    let dir = tempdir().expect("dir");
    let cache = SealedFileCache::new(1);
    let store = reopened(dir.path(), &cache, 300).await;
    let first = segments(&store)[1];
    let from = middles(&store)[1];
    let elsewhere = middles(&store)[3];
    let file = index_file(&store, first);
    let sound = std::fs::read(&file).expect("index");
    let entry_count = (sound.len() - 24) / 24;
    assert!(entry_count >= 3, "need a middle entry to zero");
    let mid = 24 + (entry_count / 2) * 24;
    let mut zeroed = sound.clone();
    zeroed[mid..mid + 24].fill(0);

    // 1. Cold page read detects the zeroed entry and rewrites the file.
    page(&store, elsewhere).await.expect("evict");
    std::fs::write(&file, &zeroed).expect("write zeroed");
    assert_eq!(page(&store, from).await.expect("read")[0], from.get());
    assert_eq!(
        std::fs::read(&file).expect("index"),
        sound,
        "cold load did not repair zeroed index"
    );

    // 2. Lookup (`search_file`) detects the zeroed entry and repairs in background.
    page(&store, elsewhere).await.expect("evict");
    std::fs::write(&file, &zeroed).expect("write zeroed");
    assert_eq!(
        store.end_offset_of(from).expect("lookup"),
        Some(from.get() + 1)
    );
    assert!(
        until(|| std::fs::read(&file).is_ok_and(|bytes| bytes == sound)).await,
        "lookup did not repair zeroed index"
    );

    // 3. Reopen (`open_sealed`) detects the zeroed entry and rewrites it.
    store.close().await.expect("close");
    drop(store);
    std::fs::write(&file, &zeroed).expect("write zeroed");
    let store = open_sharing(dir.path(), &SealedFileCache::new(4));
    assert_eq!(
        std::fs::read(&file).expect("index"),
        sound,
        "reopen did not repair zeroed index"
    );
    assert_eq!(page(&store, from).await.expect("read")[0], from.get());
}

/// **A background repair racing a close or a cut writes nothing** and does not
/// put the forgotten segment back in the cache (#4038).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_background_repair_racing_a_close_or_cut_writes_nothing() {
    for close in [true, false] {
        let dir = tempdir().expect("dir");
        let cache = SealedFileCache::new(4);
        let store = reopened(dir.path(), &cache, 300).await;
        let first = segments(&store)[1];
        let from = middles(&store)[1];
        let file = index_file(&store, first);
        std::fs::remove_file(&file).expect("remove");

        store.hold_seal(SealStep::IndexCold);
        assert_eq!(
            store.end_offset_of(from).expect("lookup"),
            Some(from.get() + 1)
        );
        assert!(
            until(|| store.seal_reached(SealStep::IndexCold) == 1).await,
            "background repair never parked, close={close}"
        );
        if close {
            store.close().await.expect("close");
        } else {
            RaftStore::truncate(&store, first).await.expect("truncate");
        }
        store.release_seals();
        // Give the unparked background repair time to run and settle.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !file.exists(),
            "background repair wrote a removed/closed segment's index (close={close})"
        );
        assert_eq!(
            cache.0.len(),
            0,
            "forgotten segment leaked into cache (close={close})"
        );
    }
}

/// **A repair whose write fails still serves reads** from the rebuilt in-memory
/// index without panicking (#4038).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repair_whose_write_fails_still_serves_reads() {
    let dir = tempdir().expect("dir");
    let cache = SealedFileCache::new(4);
    let store = reopened(dir.path(), &cache, 300).await;
    let first = segments(&store)[1];
    let from = middles(&store)[1];
    let file = index_file(&store, first);
    std::fs::remove_file(&file).expect("remove");
    // A directory at the index path makes `persist` fail with EISDIR.
    std::fs::create_dir(&file).expect("dir in the way");

    assert_eq!(page(&store, from).await.expect("read")[0], from.get());
    assert!(file.is_dir(), "directory still blocks the write");
    // The rebuilt index is still cached so a second read does not reload.
    let loads = cache.0.loads();
    assert_eq!(
        page(&store, from).await.expect("cached read")[0],
        from.get()
    );
    assert_eq!(cache.0.loads(), loads);
}

/// One entry at `index` whose record is `size` bytes.
async fn put_sized(store: &FrameStore, index: u64, size: usize) {
    let record = AppendRecord {
        payload: bytes::Bytes::from(vec![5; size]),
        timestamp_micros: 0,
        mark: RecordMark::None,
        publisher: None,
        headers: None,
    };
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    store
        .append_pending_at_timed(Index::new(index), vec![record], writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append")
        .expect("followed the log");
}
