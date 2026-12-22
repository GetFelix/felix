use std::collections::BTreeMap;

use tempfile::tempdir;

use super::*;
use crate::raft_log::frame_log::tests::sealed::{filled_sealed, keys, open_sealed, sealed_config};
use crate::raft_log::frame_log::tests::{START, config, filled};

const LABEL: &str = "t/ns/raft/0";

/// Every file under `dir` and its bytes.
fn tree(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    std::fs::read_dir(dir)
        .expect("list")
        .map(|entry| entry.expect("entry").path())
        .map(|path| {
            let bytes = std::fs::read(&path).expect("read");
            (path, bytes)
        })
        .collect()
}

fn copy_of(files: &BTreeMap<PathBuf, Vec<u8>>, to: &Path) {
    for (path, bytes) in files {
        std::fs::write(to.join(path.file_name().expect("name")), bytes).expect("write");
    }
}

/// What the examiner says of `dir`, and what an open of a copy of it does.
/// Checks on the way that the examiner changed nothing.
fn both(dir: &Path, config: &FrameLogConfig) -> (Result<ShardReport>, Result<FrameLog>) {
    let before = tree(dir);
    let report = examine(dir, LABEL, config, Vec::new()).map(|(report, _)| report);
    assert_eq!(tree(dir), before, "the examination changed the directory");
    let opened = tempdir().expect("dir");
    copy_of(&before, opened.path());
    let open = FrameLog::open(opened.path(), LABEL, config.clone(), START, None, &[]);
    (report, open)
}

fn verify_all() -> FrameLogConfig {
    FrameLogConfig {
        verify_all: true,
        ..config()
    }
}

#[test]
fn a_whole_log_is_clean_and_counted() {
    let dir = tempdir().expect("dir");
    let log = filled(dir.path(), 12);
    let next = log.next_offset();
    drop(log);
    for config in [config(), verify_all()] {
        let (report, open) = both(dir.path(), &config);
        let open = open.expect("open");
        assert_eq!(open.next_offset(), next, "{:?}", tree(dir.path()).keys());
        let report = report.expect("report");
        assert_eq!(report.startup, Startup::Clean);
        assert!(report.segments.len() > 2, "{report:?}");
        assert!(report.segments.iter().all(|s| s.damage.is_none()));
        assert!(
            report.segments[..report.segments.len() - 1]
                .iter()
                .all(|s| s.index == IndexState::Matches),
            "{report:?}"
        );
        assert_eq!(
            report.segments.last().expect("last").next_offset,
            Some(next)
        );
    }
}

/// **A flipped byte anywhere in the log gets the verdict an open gives it**,
/// with and without `verify_all`, and is shown as damage whatever the
/// verdict.
#[test]
fn a_flipped_byte_gets_the_verdict_an_open_gives_it() {
    let whole = tempdir().expect("dir");
    drop(filled(whole.path(), 12));
    let files = tree(whole.path());
    let mut hidden = 0;
    for (path, bytes) in files
        .iter()
        .filter(|(path, _)| path.extension().is_some_and(|ext| ext == "frames"))
    {
        for at in (0..bytes.len()).step_by(11) {
            let dir = tempdir().expect("dir");
            copy_of(&files, dir.path());
            let mut rotten = bytes.clone();
            rotten[at] ^= 0xFF;
            std::fs::write(dir.path().join(path.file_name().expect("name")), rotten)
                .expect("write");
            for config in [config(), verify_all()] {
                let (report, open) = both(dir.path(), &config);
                let place = format!("{} byte {at}, {config:?}", path.display());
                let report = match report {
                    Ok(report) => report,
                    Err(err) => {
                        assert!(open.is_err(), "{place}: opens, examined as {err}");
                        continue;
                    }
                };
                let refuses = matches!(report.startup, Startup::Refuse(_));
                assert_eq!(refuses, open.is_err(), "{place}: {report:?}");
                let cut = report
                    .actions
                    .iter()
                    .any(|a| !matches!(a, Action::RebuildIndex { .. }));
                let shown = report.segments.iter().any(|s| s.damage.is_some());
                // A provisional segment whose header does not decode is one a
                // crash left, and an open removes it.
                let provisional = path.to_string_lossy().contains("pending-");
                assert!(
                    refuses || shown || cut || provisional,
                    "{place} is not shown: {report:?}"
                );
                if shown && !refuses && !cut && !provisional {
                    assert!(
                        !config.verify_all,
                        "{place}: verify_all opened a damaged log"
                    );
                    hidden += 1;
                }
            }
        }
    }
    assert!(hidden > 0, "no rot an ordinary open misses was tried");
}

#[test]
fn a_torn_tail_is_a_cut() {
    let dir = tempdir().expect("dir");
    drop(filled(dir.path(), 12));
    let newest = *segment_firsts(dir.path())
        .expect("list")
        .last()
        .expect("one");
    let path = segment_path(dir.path(), newest);
    let bytes = std::fs::read(&path).expect("read");
    std::fs::write(&path, &bytes[..bytes.len() - 3]).expect("write");
    let (report, open) = both(dir.path(), &config());
    open.expect("open");
    let report = report.expect("report");
    assert_eq!(report.startup, Startup::Repair);
    assert!(matches!(
        report.actions.as_slice(),
        [Action::TruncateTail { segment, .. }] if *segment == newest.get()
    ));
}

#[test]
fn a_missing_segment_is_refused() {
    let dir = tempdir().expect("dir");
    drop(filled(dir.path(), 12));
    let second = segment_firsts(dir.path()).expect("list")[1];
    std::fs::remove_file(segment_path(dir.path(), second)).expect("remove");
    let (report, open) = both(dir.path(), &config());
    assert!(open.is_err());
    assert!(matches!(
        report.expect("report").startup,
        Startup::Refuse(_)
    ));
}

/// **A sealed log examined without its key gets the verdict an open with it
/// gives**, whatever byte is flipped, and every sealed segment is named as
/// not checked.
#[test]
fn a_sealed_log_is_checked_without_its_key_and_says_so() {
    let whole = tempdir().expect("dir");
    let keys = keys();
    filled_sealed(whole.path(), &keys, 12);
    let files = tree(whole.path());

    let (report, next) = examine(whole.path(), LABEL, &config(), Vec::new()).expect("report");
    assert_eq!(next, Some(Index::new(13)));
    assert_eq!(report.startup, Startup::Clean);
    assert_eq!(report.actions, []);
    assert!(report.segments.len() > 2, "{report:?}");
    assert_eq!(report.unchecked.len(), report.segments.len());
    assert!(report.unchecked[0].ends_with(".frames"), "{report:?}");
    let (keyed, _) =
        examine(whole.path(), LABEL, &sealed_config(&keys), Vec::new()).expect("report");
    assert_eq!(keyed.startup, Startup::Clean);
    assert_eq!(keyed.actions, []);

    for (path, bytes) in files
        .iter()
        .filter(|(path, _)| path.extension().is_some_and(|ext| ext == "frames"))
    {
        for at in (0..bytes.len()).step_by(23) {
            let dir = tempdir().expect("dir");
            copy_of(&files, dir.path());
            let mut rotten = bytes.clone();
            rotten[at] ^= 0xFF;
            std::fs::write(dir.path().join(path.file_name().expect("name")), rotten)
                .expect("write");
            let report = examine(dir.path(), LABEL, &config(), Vec::new());
            let open = open_sealed(dir.path(), &keys);
            let refused = match &report {
                Ok((report, _)) => matches!(report.startup, Startup::Refuse(_)),
                Err(_) => true,
            };
            let place = format!("{} byte {at}", path.display());
            assert_eq!(refused, open.is_err(), "{place}: {report:?}");
        }
    }
}
