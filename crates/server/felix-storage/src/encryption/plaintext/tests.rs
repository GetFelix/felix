use tempfile::tempdir;

use super::*;

#[test]
fn an_older_scan_finishing_last_does_not_replace_a_newer_count() {
    let dir = tempdir().unwrap();
    opened(dir.path());
    settle();
    let older = generation();
    let newer = generation();
    measured(dir.path(), newer, 1);
    measured(dir.path(), older, 5);
    assert_eq!(count_of(dir.path()), Some(1));
    closed(dir.path());
}
