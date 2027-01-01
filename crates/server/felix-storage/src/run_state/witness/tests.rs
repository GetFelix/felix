//! A directory is witnessed only as the last run on it left it, in the boot
//! that run wrote the witness in.
use super::*;

const BOOT: Option<BootId> = Some(BootId::from_bytes([1; 16]));
const REBOOTED: Option<BootId> = Some(BootId::from_bytes([2; 16]));

struct Dirs {
    root: tempfile::TempDir,
    shm: tempfile::TempDir,
}

impl Dirs {
    fn new() -> Self {
        Self {
            root: tempfile::tempdir().expect("root"),
            shm: tempfile::tempdir().expect("shm"),
        }
    }

    fn run(&self, token: u8) -> bool {
        witness(self.root.path(), Some(self.shm.path()), BOOT, [token; 16]).expect("witness")
    }

    fn witnessed_in(&self, boot: Option<BootId>) -> bool {
        witnessed(self.root.path(), Some(self.shm.path()), boot)
    }

    fn copy_token(&self) -> Vec<u8> {
        std::fs::read(self.root.path().join(TOKEN_FILE_NAME)).expect("read the token")
    }

    fn restore_token(&self, copy: &[u8]) {
        std::fs::write(self.root.path().join(TOKEN_FILE_NAME), copy).expect("restore");
    }
}

#[test]
fn the_directory_the_last_run_left_is_witnessed() {
    let dirs = Dirs::new();
    assert!(!dirs.witnessed_in(BOOT), "nothing ran yet");
    assert!(dirs.run(1));
    assert!(dirs.witnessed_in(BOOT));
}

/// A copy taken before the last run began holds that run's predecessor's
/// token.
#[test]
fn a_copy_from_before_the_last_run_is_not_witnessed() {
    let dirs = Dirs::new();
    dirs.run(1);
    let copy = dirs.copy_token();
    dirs.run(2);
    dirs.restore_token(&copy);
    assert!(!dirs.witnessed_in(BOOT));
}

#[test]
fn nothing_is_witnessed_after_a_reboot() {
    let dirs = Dirs::new();
    dirs.run(1);
    assert!(!dirs.witnessed_in(REBOOTED));
    assert!(!dirs.witnessed_in(None));
}

/// The same bytes at another path, as a directory copied or moved there is.
#[test]
fn another_directory_with_the_same_token_is_not_witnessed() {
    let dirs = Dirs::new();
    dirs.run(1);
    let elsewhere = tempfile::tempdir().expect("elsewhere");
    std::fs::write(elsewhere.path().join(TOKEN_FILE_NAME), dirs.copy_token()).expect("copy");
    assert!(!witnessed(elsewhere.path(), Some(dirs.shm.path()), BOOT));
}

/// A run that could not write its witness leaves none, so the copy the one
/// before it witnessed is not taken for the current directory.
#[test]
fn a_run_without_a_witness_removes_the_last_one() {
    let dirs = Dirs::new();
    dirs.run(1);
    let copy = dirs.copy_token();
    assert!(!witness(dirs.root.path(), Some(dirs.shm.path()), None, [2; 16]).expect("run"));
    assert!(!dirs.witnessed_in(BOOT));
    dirs.restore_token(&copy);
    assert!(!dirs.witnessed_in(BOOT));
}

#[test]
fn without_a_place_for_witnesses_nothing_is_witnessed() {
    let dirs = Dirs::new();
    assert!(!witness(dirs.root.path(), None, BOOT, [1; 16]).expect("run"));
    assert!(!witnessed(dirs.root.path(), None, BOOT));
    assert_eq!(dirs.copy_token(), hex(&[1; 16]).as_bytes());
}

#[test]
fn an_unreadable_token_is_not_witnessed() {
    let dirs = Dirs::new();
    dirs.run(1);
    dirs.restore_token(b"\xff\xfe");
    assert!(!dirs.witnessed_in(BOOT));
    std::fs::remove_file(dirs.root.path().join(TOKEN_FILE_NAME)).expect("remove");
    assert!(!dirs.witnessed_in(BOOT));
}

/// Another user's witness for the same directory has a name of its own, so
/// a start never has to remove one it may not own, and never reads it.
#[test]
fn another_users_witness_is_left_alone() {
    let dirs = Dirs::new();
    let ours = witness_path(dirs.root.path(), dirs.shm.path()).expect("ours");
    let theirs = witness_path_for(dirs.root.path(), dirs.shm.path(), user().wrapping_add(1))
        .expect("theirs");
    assert_ne!(ours, theirs);
    std::fs::write(&theirs, b"another user's witness").expect("theirs");
    assert!(dirs.run(1));
    assert!(dirs.witnessed_in(BOOT));
    assert_eq!(
        std::fs::read(&theirs).expect("still there"),
        b"another user's witness"
    );
}

#[test]
fn restore_bounds_merge_monotonically_and_survive_witness_runs() {
    let dirs = Dirs::new();
    let root = dirs.root.path();
    let shm = Some(dirs.shm.path());
    assert_eq!(recorded_restore_bound(root, shm, "s0"), None);
    assert_eq!(recorded_restore_bound(root, None, "s0"), None);

    record_restore_bound(
        root,
        None,
        "s0",
        RestoreBound {
            index: 100,
            offset: Some(200),
        },
    );
    assert_eq!(recorded_restore_bound(root, shm, "s0"), None);

    record_restore_bound(
        root,
        shm,
        "s0",
        RestoreBound {
            index: 50,
            offset: None,
        },
    );
    record_restore_bound(
        root,
        shm,
        "s0",
        RestoreBound {
            index: 40,
            offset: Some(90),
        },
    );
    record_restore_bound(
        root,
        shm,
        "s1",
        RestoreBound {
            index: 10,
            offset: None,
        },
    );
    // Re-running witness() must leave .restore untouched.
    assert!(dirs.run(7));
    assert_eq!(
        recorded_restore_bound(root, shm, "s0"),
        Some(RestoreBound {
            index: 50,
            offset: Some(90),
        })
    );
    assert_eq!(
        recorded_restore_bound(root, shm, "s1"),
        Some(RestoreBound {
            index: 10,
            offset: None,
        })
    );
    // Another root directory does not inherit this root's bounds.
    let other = tempfile::tempdir().expect("other");
    assert_eq!(recorded_restore_bound(other.path(), shm, "s0"), None);
}
