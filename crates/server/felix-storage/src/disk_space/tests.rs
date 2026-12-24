use super::*;

#[test]
fn a_real_directory_reports_its_volume() {
    let dir = tempfile::tempdir().expect("dir");
    let space = DiskSpace::of(dir.path()).expect("statvfs");
    assert!(space.total > 0);
    assert!(space.free <= space.total);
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
