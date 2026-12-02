//! The crash model on a real tree: what a flush captures and what a crash
//! rebuilds from it.

use super::*;
use crate::io::writeback::*;

/// Flush a file the test opened with `std::fs`.
fn sync_os(file: &File) {
    let file = crate::fs::from_os(file.try_clone().expect("clone"));
    crate::io::sync_data(&file).expect("sync");
}

fn bytes(len: usize, fill: u8) -> Vec<u8> {
    vec![fill; len]
}

/// The tree-level half: a file flushed and its directory flushed comes back;
/// one never flushed may come back empty or not at all.
#[test]
fn directory_entries_and_contents_follow_their_flushes() {
    let root = tempfile::tempdir().expect("dir");
    let observer = PowerLoss::install(root.path()).expect("install");

    let flushed = root.path().join("flushed");
    let file = File::create(&flushed).expect("create");
    std::io::Write::write_all(&mut &file, b"durable").expect("write");
    sync_os(&file);
    crate::io::sync_dir(root.path()).expect("sync dir");
    std::io::Write::write_all(&mut &file, b" and not").expect("write more");

    std::fs::write(root.path().join("never-flushed"), b"volatile").expect("write");
    assert!(observer.counts().data >= 1 && observer.counts().dir >= 1);

    let mut saw_missing = false;
    for seed in 0..64 {
        let image = tempfile::tempdir().expect("image");
        observer
            .crash(seed, Writeback::AnySubset, image.path())
            .expect("crash");
        let after = std::fs::read(image.path().join("flushed")).expect("flushed file survives");
        assert!(after.starts_with(b"durable"), "seed {seed}: {after:?}");
        match std::fs::read(image.path().join("never-flushed")) {
            Ok(contents) => assert!(
                contents.len() <= 8
                    && contents
                        .iter()
                        .zip(b"volatile")
                        .all(|(got, wrote)| got == wrote || *got == 0),
                "seed {seed}: {contents:?}",
            ),
            Err(_) => saw_missing = true,
        }
    }
    assert!(saw_missing, "an unflushed create never went missing");
}

/// An unflushed rename is one change: the crash image has the file under
/// its old name or its new one, never both and never neither.
#[test]
fn an_unflushed_rename_comes_back_under_one_name() {
    let (mut old, mut new) = (0, 0);
    for seed in 0..64 {
        let root = tempfile::tempdir().expect("dir");
        let observer = PowerLoss::install(root.path()).expect("install");
        let file = File::create(root.path().join("state.tmp")).expect("create");
        std::io::Write::write_all(&mut &file, b"durable").expect("write");
        sync_os(&file);
        crate::io::sync_dir(root.path()).expect("sync dir");
        std::fs::rename(root.path().join("state.tmp"), root.path().join("state")).expect("rename");

        let image = tempfile::tempdir().expect("image");
        observer
            .crash(seed, Writeback::AnySubset, image.path())
            .expect("crash");
        let has = |name: &str| image.path().join(name).exists();
        match (has("state.tmp"), has("state")) {
            (true, false) => old += 1,
            (false, true) => new += 1,
            other => panic!("seed {seed}: {other:?}"),
        }
    }
    assert!(old > 0 && new > 0, "{old} {new}");
}

/// A large file is read from the page its last capture ended in, so a change
/// before that page is not seen, while one that shrank is read whole again.
/// Small files are always read whole, since they may be rewritten in place.
#[test]
fn a_growing_large_file_is_captured_from_where_the_last_capture_ended() {
    let root = tempfile::tempdir().expect("dir");
    let observer = PowerLoss::install(root.path()).expect("install");
    let captured = |file: &File| {
        let inode = Inode::of(&file.metadata().expect("stat"), file);
        observer
            .state
            .lock()
            .files
            .get(&inode)
            .cloned()
            .expect("captured")
    };
    // Through its own handle: on Linux a positional write to an O_APPEND file
    // ignores the offset and appends.
    let rewrite_first_byte = |name: &str, byte: u8| {
        let file = File::options()
            .write(true)
            .open(root.path().join(name))
            .expect("open");
        std::os::unix::fs::FileExt::write_at(&file, &[byte], 0).expect("rewrite");
    };

    let large = File::options()
        .create(true)
        .read(true)
        .append(true)
        .open(root.path().join("segment"))
        .expect("create");
    let first = bytes(WHOLE_FILE_UP_TO as usize + 100, 1);
    std::io::Write::write_all(&mut &large, &first).expect("write");
    sync_os(&large);
    assert_eq!(captured(&large), first);

    rewrite_first_byte("segment", 9);
    std::io::Write::write_all(&mut &large, &bytes(PAGE, 2)).expect("append");
    sync_os(&large);
    let after = captured(&large);
    assert_eq!(after.len(), first.len() + PAGE);
    assert_eq!(after[0], 1, "the page before the last capture was re-read");
    assert_eq!(&after[first.len()..], &bytes(PAGE, 2)[..]);

    large.set_len(10).expect("shrink");
    sync_os(&large);
    assert_eq!(captured(&large), [9, 1, 1, 1, 1, 1, 1, 1, 1, 1]);

    let small = File::create(root.path().join("index")).expect("create");
    std::io::Write::write_all(&mut &small, &bytes(PAGE, 1)).expect("write");
    sync_os(&small);
    rewrite_first_byte("index", 9);
    sync_os(&small);
    assert_eq!(captured(&small)[0], 9);
}

/// A large file overwritten in place through the `io` seam below what its
/// last capture covered, as the mark log is, is captured from the write, and
/// a crash before the next flush can tear the overwrite.
#[test]
fn an_in_place_write_below_the_captured_length_is_captured_and_can_tear() {
    let root = tempfile::tempdir().expect("dir");
    let observer = PowerLoss::install(root.path()).expect("install");
    let file = crate::fs::OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(root.path().join("marks"))
        .expect("create");
    // The mark log's file is created durably. Without this, a seed may drop
    // the unsynced name and the crash image has no file to look at.
    crate::io::sync_dir(root.path()).expect("sync the directory");
    let len = WHOLE_FILE_UP_TO as usize * 2;
    crate::io::write_at(&file, &bytes(len, 0), 0).expect("zeros");
    crate::io::sync_data(&file).expect("sync");
    // Through the cursor, as the mark log writes.
    std::io::Seek::seek(&mut &file, std::io::SeekFrom::Start(0)).expect("seek");
    crate::io::write_all(&file, &bytes(PAGE, 7)).expect("overwrite");
    crate::io::sync_data(&file).expect("sync");
    let os = crate::io::os_file(&file).expect("a descriptor");
    let inode = Inode::of(&os.metadata().expect("stat"), os);
    let synced = observer.state.lock().files[&inode].clone();
    assert_eq!(synced.len(), len);
    assert_eq!(&synced[..PAGE], &bytes(PAGE, 7)[..]);

    crate::io::write_at(&file, &bytes(PAGE, 8), PAGE as u64).expect("overwrite");
    let mut torn = false;
    for seed in 0..64 {
        let image = tempfile::tempdir().expect("image");
        observer
            .crash(seed, Writeback::AnySubset, image.path())
            .expect("crash");
        let after = std::fs::read(image.path().join("marks")).expect("marks");
        assert_eq!(&after[..PAGE], &bytes(PAGE, 7)[..], "seed {seed}");
        let page = &after[PAGE..2 * PAGE];
        torn |= page.contains(&8) && page.contains(&0);
    }
    assert!(torn, "the unsynced overwrite never tore");
}

/// A file that gets the inode number of one deleted before it is a new
/// file: its first capture is read whole, not spliced onto the old file's
/// bytes, and a crash that brings the old name back gives it the old bytes.
///
/// The filesystem decides whether a number is reused, so the test files the
/// old file's state under the new file's number itself.
#[test]
fn a_reused_inode_number_is_a_new_file() {
    let root = tempfile::tempdir().expect("dir");
    let observer = PowerLoss::install(root.path()).expect("install");
    let old_bytes = bytes(WHOLE_FILE_UP_TO as usize + PAGE, 1);
    let old = File::create(root.path().join("old")).expect("create");
    if old.metadata().expect("stat").created().is_err() {
        eprintln!("skipped: this filesystem records no birth time");
        return;
    }
    std::io::Write::write_all(&mut &old, &old_bytes).expect("write");
    sync_os(&old);
    crate::io::sync_dir(root.path()).expect("sync dir");
    let old_key = Inode::of(&old.metadata().expect("stat"), &old);
    drop(old);
    std::fs::remove_file(root.path().join("old")).expect("unlink");

    let new = File::create(root.path().join("new")).expect("create");
    let new_key = Inode::of(&new.metadata().expect("stat"), &new);
    {
        let reused = Inode {
            born: old_key.born,
            ..new_key
        };
        let mut state = observer.state.lock();
        let durable = state.files.remove(&old_key).expect("old file captured");
        state.files.insert(reused, durable);
        let canonical = root.path().canonicalize().expect("canonical");
        let listing = state.dirs.get_mut(&canonical).expect("dir captured");
        listing.insert("old".into(), Entry::File(reused));
    }
    let new_bytes = bytes(WHOLE_FILE_UP_TO as usize + 3 * PAGE, 2);
    std::io::Write::write_all(&mut &new, &new_bytes).expect("write");
    sync_os(&new);

    let captured = observer
        .state
        .lock()
        .files
        .get(&new_key)
        .cloned()
        .expect("captured");
    assert_eq!(captured, new_bytes, "spliced onto the old file's bytes");

    for seed in 0..32 {
        let image = tempfile::tempdir().expect("image");
        observer
            .crash(seed, Writeback::AnySubset, image.path())
            .expect("crash");
        if let Ok(after) = std::fs::read(image.path().join("old")) {
            assert_eq!(
                after, old_bytes,
                "seed {seed}: the old name came back with other bytes"
            );
        }
        if let Ok(after) = std::fs::read(image.path().join("new")) {
            assert_eq!(after, new_bytes, "seed {seed}");
        }
    }
}

/// Two files that differ only in inode generation (same number, same coarse
/// birth time) are different files, so the second is not spliced onto the first.
#[test]
fn a_key_differing_only_in_generation_is_a_new_file() {
    let root = tempfile::tempdir().expect("dir");
    let observer = PowerLoss::install(root.path()).expect("install");
    let new = File::create(root.path().join("new")).expect("create");
    let new_key = Inode::of(&new.metadata().expect("stat"), &new);
    let Some(generation) = new_key.generation else {
        eprintln!("skipped: this filesystem reports no inode generation");
        return;
    };
    let stale = Inode {
        generation: Some(generation ^ 1),
        ..new_key
    };
    let old_bytes = bytes(WHOLE_FILE_UP_TO as usize + PAGE, 1);
    observer.state.lock().files.insert(stale, old_bytes);

    let new_bytes = bytes(WHOLE_FILE_UP_TO as usize + 3 * PAGE, 2);
    std::io::Write::write_all(&mut &new, &new_bytes).expect("write");
    sync_os(&new);

    let captured = observer
        .state
        .lock()
        .files
        .get(&new_key)
        .cloned()
        .expect("captured");
    assert_eq!(captured, new_bytes, "spliced onto the other generation");
}

#[test]
fn the_power_loss_directive_needs_a_seed_and_a_directory() {
    use super::trigger::directive;
    assert_eq!(
        directive("fsync_delay_ms=0\npower_loss=7\npower_loss_into=/tmp/image\n"),
        Some((7, "/tmp/image".into()))
    );
    assert_eq!(directive("power_loss=7\n"), None);
    assert_eq!(
        directive("power_loss=x\npower_loss_into=/tmp/image\n"),
        None
    );
    assert_eq!(directive("power_loss_into=/tmp/image\n"), None);
}
