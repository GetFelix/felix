//! A shard directory the hybrid engine wrote still opens: its retired files
//! are removed without being read.

use super::*;

/// Every file the hybrid kept that nothing reads any more, each holding bytes
/// no decoder would take.
const RETIRED: &[&str] = &[
    "replica-set",
    "replica-set.tmp.41.7",
    "switch-seal",
    "switch-seal.tmp",
];

fn names(dir: &TempDir) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.path())
        .expect("read dir")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    names.sort();
    names
}

#[tokio::test]
async fn a_directory_with_hybrid_files_opens_and_drops_them() {
    for raft_log in [false, true] {
        let config = LogConfig {
            raft_log,
            ..config(FsyncMode::OnCommit)
        };
        let dir = tempdir().expect("tempdir");
        let log = DiskLog::open(dir.path(), "t/ns/s/0", config.clone()).expect("open");
        if !raft_log {
            log.append(&[record("kept")]).await.expect("append");
        }
        let tail = log.tail_offset().await.expect("tail");
        log.close().await.expect("close");
        let before = names(&dir);
        for name in RETIRED {
            std::fs::write(dir.path().join(name), b"\xffnot a hybrid file").expect("write");
        }

        let log = DiskLog::open(dir.path(), "t/ns/s/0", config)
            .expect("a directory with hybrid files opens");
        assert_eq!(names(&dir), before, "raft_log {raft_log}");
        assert_eq!(log.tail_offset().await.expect("tail"), tail);
        log.close().await.expect("close");
    }
}
