use super::*;

#[test]
fn a_real_directory_reports_its_volume() {
    let dir = tempfile::tempdir().expect("dir");
    let space = DiskSpace::of(dir.path()).expect("statvfs");
    assert!(space.total > 0);
    assert!(space.free <= space.usable && space.usable <= space.total);
}

/// ext4 keeps a twentieth back for root, so the broker never sees it free.
#[test]
fn what_is_kept_for_root_is_not_usable() {
    // 1000 blocks, 50 of them kept back and 200 in use.
    let space = from_blocks(4096, 1000, 800, 750);
    assert_eq!(space.free, 750 * 4096);
    assert_eq!(space.usable, 950 * 4096);
    assert_eq!(space.total, 1000 * 4096);
    // Nothing kept back.
    assert_eq!(from_blocks(4096, 1000, 800, 800).usable, 1000 * 4096);
}

#[test]
fn a_missing_directory_is_an_error() {
    let dir = tempfile::tempdir().expect("dir");
    let missing = DiskSpace::of(&dir.path().join("missing"));
    assert_eq!(
        missing.expect_err("no such directory").kind(),
        io::ErrorKind::NotFound
    );
}
