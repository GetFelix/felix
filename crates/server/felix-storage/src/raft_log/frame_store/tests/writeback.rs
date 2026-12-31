//! Appends leave the disk to the syncs (#3732). Starting writeback every
//! 16 MiB written raised p99 on a periodic rf3 bench, and the ceiling budget
//! already keeps the Raft core off a slow seal.

use super::*;

/// **An append starts no flush of its own.** A periodic store whose timer
/// never comes during the test syncs nothing while far more is written
/// than any writeback threshold, until a sync is asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn appends_under_periodic_start_no_flush() {
    let dir = tempdir().expect("dir");
    let mut config = frame_config(FsyncMode::Periodic {
        interval: Duration::from_secs(3600),
    });
    // Big enough that 40 MiB rolls no segment, whose seal would flush.
    config.frames.segment_bytes = 64 << 20;
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", config).expect("open");
    for at in (0..80).step_by(4) {
        put_big(&store, at).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        (store.syncs(), store.durable_offset()),
        (0, 0),
        "an append flushed the log"
    );
    store.sync().await.expect("sync");
    assert_eq!(store.durable_offset(), 80);
    store.close().await.expect("close");
}

/// **No production file in `felix-storage` calls `sync_file_range`.** The
/// `writebacks()` counter went away with the 16 MiB writeback (#3732), so
/// this guards against bringing the Linux-only call back (#3748).
#[test]
fn storage_sources_do_not_call_sync_file_range() {
    fn strip_comments(source: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(source.len());
        let bytes = source.as_bytes();
        let mut i = 0;
        let mut block_depth = 0usize;
        while i < bytes.len() {
            if block_depth > 0 {
                if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                    block_depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                    block_depth -= 1;
                    i += 2;
                } else {
                    if bytes[i] == b'\n' {
                        out.push(b'\n');
                    }
                    i += 1;
                }
            } else if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
                while i < bytes.len() && bytes[i] != b'\n' {
                    i += 1;
                }
            } else if bytes[i] == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                block_depth = 1;
                i += 2;
            } else {
                out.push(bytes[i]);
                i += 1;
            }
        }
        out
    }

    fn visit(dir: &Path, hits: &mut Vec<String>) {
        for entry in std::fs::read_dir(dir).expect("read_dir") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == "tests") {
                    continue;
                }
                visit(&path, hits);
            } else if path.extension().is_some_and(|ext| ext == "rs")
                && path.file_name().is_none_or(|name| name != "tests.rs")
            {
                let text = std::fs::read_to_string(&path).expect("read source");
                let code = strip_comments(&text);
                if String::from_utf8_lossy(&code).contains("sync_file_range") {
                    hits.push(path.display().to_string());
                }
            }
        }
    }

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut hits = Vec::new();
    visit(&root, &mut hits);
    assert!(
        hits.is_empty(),
        "sync_file_range found in felix-storage sources: {hits:?}"
    );
}
