//! Membership, counter, group and conditional piece records: refused by a
//! stream log's append, and read back at their own offsets.

use super::*;
use crate::log::{CondPiece, RecordMark};

const LOG_KINDS: [RecordMark; 5] = [
    RecordMark::Membership,
    RecordMark::CounterDelta,
    RecordMark::CounterCheckpoint,
    RecordMark::Group,
    RecordMark::CondPiece(CondPiece {
        position: 1,
        len: 3,
    }),
];

/// A stream log writes none of these kinds. An append holding one is
/// refused, alone or behind other records, and the log takes ordinary
/// appends afterwards.
#[tokio::test]
async fn an_append_refuses_the_log_kinds() {
    let dir = tempdir().expect("dir");
    let log = open(&dir, FsyncMode::OnCommit);
    log.append(&records(&["a"])).await.expect("append");
    for mark in LOG_KINDS {
        for batch in [
            vec![AppendRecord {
                mark,
                ..record("x")
            }],
            vec![
                record("y"),
                AppendRecord {
                    mark,
                    ..record("x")
                },
            ],
        ] {
            assert!(
                matches!(
                    log.append(&batch).await.expect_err("log kind"),
                    StorageError::Unsupported(_)
                ),
                "{mark:?}"
            );
        }
    }
    assert_eq!(log.tail_offset().await.expect("tail"), 1);
    log.append(&records(&["b"])).await.expect("append");
    assert_eq!(read_all(&log, 0).await, ["a", "b"]);
}

/// The kinds hold consecutive offsets between ordinary
/// records, a read returns them with their marks, and a reopen scans them as
/// valid records.
#[tokio::test]
async fn the_log_kinds_keep_their_offsets_and_survive_a_reopen() {
    let dir = tempdir().expect("dir");
    let log = open(&dir, FsyncMode::OnCommit);
    log.append(&records(&["a"])).await.expect("append");
    let mut batch = vec![record("b")];
    batch.extend(LOG_KINDS.map(|mark| AppendRecord {
        mark,
        ..record("x")
    }));
    batch.push(record("c"));
    let appended = log
        .append_at_generation_for_tests(&batch, 2)
        .await
        .expect("append");
    assert_eq!((appended.first_offset, appended.last_offset), (1, 7));

    let expected = vec![
        (0, RecordMark::None),
        (1, RecordMark::None),
        (2, RecordMark::Membership),
        (3, RecordMark::CounterDelta),
        (4, RecordMark::CounterCheckpoint),
        (5, RecordMark::Group),
        (6, LOG_KINDS[4]),
        (7, RecordMark::None),
    ];
    let marks = |records: Vec<LogRecord>| -> Vec<(Offset, RecordMark)> {
        records.into_iter().map(|r| (r.offset, r.mark)).collect()
    };
    let page = log
        .read_range(ReadRange {
            start: 0,
            max_bytes: usize::MAX,
        })
        .await
        .expect("read");
    assert_eq!(page.next, 8);
    assert_eq!(marks(page.records), expected);
    drop(log);

    let log = open(&dir, FsyncMode::OnCommit);
    assert_eq!(log.tail_offset().await.expect("tail"), 8);
    let page = log
        .read_range(ReadRange {
            start: 0,
            max_bytes: usize::MAX,
        })
        .await
        .expect("read");
    assert_eq!(marks(page.records), expected);
}

/// A Raft log takes a consumer group's record and a conditional batch's
/// records, which a stream log refuses: on a Raft stream shard each is an
/// entry in the shard's log.
#[tokio::test]
async fn a_raft_log_takes_group_and_conditional_records() {
    let dir = tempdir().expect("dir");
    let log = DiskLog::open(
        dir.path(),
        "t/ns/s/0",
        LogConfig {
            raft_log: true,
            ..config(FsyncMode::OnCommit)
        },
    )
    .expect("open");
    let generation = log.accepted_generation() + 1;
    log.accept_generation(generation, Some("a"))
        .await
        .expect("accept");
    log.record_generation(generation, 0).expect("record");
    log.lead_at(generation);
    let group = AppendRecord {
        mark: RecordMark::Group,
        ..record("g")
    };
    let piece = |position| AppendRecord {
        mark: RecordMark::CondPiece(CondPiece { position, len: 2 }),
        ..record("c")
    };
    log.append(&[record("a"), group, piece(0), piece(1)])
        .await
        .expect("append");
    let page = log
        .read_range(ReadRange {
            start: 0,
            max_bytes: usize::MAX,
        })
        .await
        .expect("read");
    let marks: Vec<_> = page.records.iter().map(|r| (r.offset, r.mark)).collect();
    assert_eq!(
        marks,
        [
            (0, RecordMark::None),
            (1, RecordMark::Group),
            (2, piece(0).mark),
            (3, piece(1).mark),
        ]
    );
}
