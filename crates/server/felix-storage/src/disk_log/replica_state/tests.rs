//! The file's own promises: it round-trips, it is absent as zero, and a copy
//! that does not decode is an error rather than a zero.
use super::*;

#[test]
fn state_round_trips() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = ReplicaState {
        accepted_generation: 7,
        commit_offset: 1234,
        hold_at_commit: true,
        committed_generation: 0,
    };
    store(dir.path(), &state).expect("store");
    assert_eq!(load(dir.path()).expect("load"), state);
}

#[test]
fn an_absent_file_reads_as_nothing_accepted() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert_eq!(load(dir.path()).expect("load"), ReplicaState::default());
}

#[test]
fn a_damaged_file_fails_rather_than_reading_as_zero() {
    // Zero would accept any leader, which is what this file exists to stop.
    let dir = tempfile::tempdir().expect("tempdir");
    store(
        dir.path(),
        &ReplicaState {
            accepted_generation: 3,
            commit_offset: 10,
            hold_at_commit: false,
            committed_generation: 0,
        },
    )
    .expect("store");
    let path = dir.path().join(FILE_NAME);
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[9] ^= 0xFF;
    std::fs::write(&path, bytes).expect("write");
    assert!(load(dir.path()).is_err());
}

#[test]
fn a_file_with_no_flags_reads_as_not_held() {
    // What a build that predates the hold wrote: the flags were a reserved zero.
    let state = ReplicaState {
        accepted_generation: 2,
        commit_offset: 5,
        hold_at_commit: false,
        committed_generation: 0,
    };
    let bytes = state.encode();
    assert_eq!(&bytes[6..8], &[0, 0]);
    assert_eq!(ReplicaState::decode(&bytes), Some(state));
}

#[test]
fn the_committed_generation_round_trips_and_leaves_other_files_as_they_were() {
    let plain = ReplicaState {
        accepted_generation: 4,
        commit_offset: 9,
        hold_at_commit: false,
        committed_generation: 0,
    };
    // What builds before the field wrote, byte for byte.
    assert_eq!(plain.encode().len(), 28);
    assert_eq!(&plain.encode()[4..6], &[0, 1]);

    let dir = tempfile::tempdir().expect("tempdir");
    let state = ReplicaState {
        committed_generation: 3,
        ..plain
    };
    store(dir.path(), &state).expect("store");
    assert_eq!(load(dir.path()).expect("load"), state);
    // A file cut to the older length is damage, not the older format.
    assert_eq!(ReplicaState::decode(&state.encode()[..28]), None);
}

fn raft_state(commit_offset: u64) -> ReplicaState {
    ReplicaState {
        accepted_generation: 5,
        commit_offset,
        hold_at_commit: true,
        committed_generation: 4,
    }
}

#[test]
fn a_raft_log_overwrites_its_slots_in_place_without_a_directory_sync() {
    use std::os::unix::fs::MetadataExt;

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(FILE_NAME);
    store(dir.path(), &state_with_no_commit()).expect("store");
    assert_eq!(std::fs::read(&path).expect("read").len(), 28);
    store(dir.path(), &raft_state(10)).expect("store");
    let inode = std::fs::metadata(&path).expect("metadata").ino();
    crate::io::DIR_SYNCS.with(|syncs| syncs.borrow_mut().clear());
    for commit in 11..15 {
        store(dir.path(), &raft_state(commit)).expect("store");
        assert_eq!(load(dir.path()).expect("load"), raft_state(commit));
    }
    assert_eq!(std::fs::metadata(&path).expect("metadata").ino(), inode);
    assert_eq!(std::fs::read(&path).expect("read").len(), SLOTTED_LEN);
    assert!(crate::io::DIR_SYNCS.with(|syncs| syncs.borrow().is_empty()));
    // A state with no committed generation stays in the slots.
    store(dir.path(), &state_with_no_commit()).expect("store");
    assert_eq!(load(dir.path()).expect("load"), state_with_no_commit());
}

fn state_with_no_commit() -> ReplicaState {
    ReplicaState {
        accepted_generation: 2,
        commit_offset: 3,
        hold_at_commit: false,
        committed_generation: 0,
    }
}

#[test]
fn a_torn_slot_reads_back_the_state_before_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join(FILE_NAME);
    store(dir.path(), &raft_state(10)).expect("store");
    store(dir.path(), &raft_state(11)).expect("store");
    // The second write went to the second slot. Tear it.
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[SLOT_STRIDE + 20] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("write");
    assert_eq!(load(dir.path()).expect("load"), raft_state(10));
    // The next write takes the torn slot and is read back.
    store(dir.path(), &raft_state(12)).expect("store");
    assert_eq!(load(dir.path()).expect("load"), raft_state(12));
    // Damage to both is an error, never zero.
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[20] ^= 0xFF;
    bytes[SLOT_STRIDE + 20] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("write");
    assert!(load(dir.path()).is_err());
    assert!(store(dir.path(), &raft_state(13)).is_err());
}

/// A crash at every step of an in-place slot write, on the simulator's
/// filesystem: a write that returned is never lost, and one cut short
/// reads back as the state before it or the new one. Built with `sim`.
#[cfg(feature = "sim")]
#[test]
fn a_crash_at_each_step_of_a_slot_write_keeps_the_old_state_or_the_new() {
    use crate::disk_log::crash_point;

    struct Sim(PathBuf);
    impl Drop for Sim {
        fn drop(&mut self) {
            crate::sim_fs::unregister_root(&self.0);
        }
    }
    let sim = |stop: usize, seed: u64| {
        let root = std::env::temp_dir().join(format!(
            "felix-simfs-replica-slots-{}-{stop}-{seed}",
            std::process::id()
        ));
        crate::sim_fs::register_root(&root);
        let dir = root.join("log");
        crate::io::create_dir_all_durable(&dir).expect("dir");
        // Both slots written once, so the next write overwrites the older.
        store(&dir, &raft_state(10)).expect("store");
        store(&dir, &raft_state(11)).expect("store");
        (Sim(root), dir)
    };

    let steps = {
        let (_sim, dir) = sim(usize::MAX, 0);
        crash_point::watch(&dir, None);
        store(&dir, &raft_state(12)).expect("store");
        crash_point::unwatch(&dir)
    };
    assert!(steps >= 3, "only {steps} steps");
    for stop in 0..=steps {
        for seed in 0..8 {
            let (sim, dir) = sim(stop, seed);
            crash_point::watch(&dir, Some(stop));
            let saved = store(&dir, &raft_state(12)).is_ok();
            crash_point::unwatch(&dir);
            assert_eq!(saved, stop == steps, "stop {stop}");
            crate::sim_fs::crash(&sim.0, seed).expect("crash");
            let found = load(&dir).expect("load");
            let at = format!("stopped before step {stop} of {steps}, seed {seed}");
            if saved {
                assert_eq!(found, raft_state(12), "{at}: a finished write was lost");
            } else {
                assert!(
                    found == raft_state(11) || found == raft_state(12),
                    "{at}: read back {found:?}"
                );
            }
        }
    }
}
