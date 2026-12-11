use super::*;

/// A broker that read a fault file mid-rewrite would see it empty, which for
/// the partition file means no partition. A handle opened before the rewrite
/// stands in for that reader: it must still see all of the old contents.
#[test]
fn a_fault_file_is_replaced_and_never_rewritten_in_place() {
    use std::io::Read;

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("peer-partition");
    replace_file(&path, "broker-1\nbroker-2").expect("first write");
    let mut reader = std::fs::File::open(&path).expect("open the file a broker is reading");

    replace_file(&path, "broker-1").expect("heal one peer");

    let mut seen = String::new();
    reader.read_to_string(&mut seen).expect("read");
    assert_eq!(
        seen, "broker-1\nbroker-2",
        "the rewrite went through the file a reader had open"
    );
    assert_eq!(std::fs::read_to_string(&path).expect("reread"), "broker-1");
    let left: Vec<_> = std::fs::read_dir(dir.path())
        .expect("list")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    assert_eq!(left, ["peer-partition"], "the staged file is gone");
}

/// Token files are rewritten by a renewal timer while a restart may write the
/// same file, so concurrent writers must each land whole.
#[test]
fn concurrent_replacements_each_land_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("node-token");
    replace_file(&path, "start").expect("first write");
    let bodies: Vec<String> = (0..4)
        .map(|writer| format!("{writer}").repeat(64 * 1024))
        .collect();
    std::thread::scope(|scope| {
        for body in &bodies {
            let path = &path;
            scope.spawn(move || {
                for _ in 0..200 {
                    replace_file(path, body).expect("replace");
                }
            });
        }
        scope.spawn(|| {
            for _ in 0..2000 {
                let seen = std::fs::read_to_string(&path).expect("read");
                assert!(
                    seen == "start" || bodies.contains(&seen),
                    "read a torn file of {} bytes",
                    seen.len()
                );
            }
        });
    });
    let left = std::fs::read_dir(dir.path()).expect("list").count();
    assert_eq!(left, 1, "a staged file was left behind");
}
