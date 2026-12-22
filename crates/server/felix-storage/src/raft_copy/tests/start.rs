//! Starting a copy in a re-formed epoch, and a power cut at every step of it.

use crate::log::Index;
use std::collections::BTreeSet;
use std::path::Path;

use bytes::Bytes;
use openraft::storage::RaftLogStorage;

use super::*;
use crate::disk_log::crash_point;
use crate::log::ReadRange;
use crate::raft_log::tests::writes::append_flushed;
use crate::raft_log::tests::{Codec, Types, blank, log_id, normal};
use crate::raft_log::{LogPoint, RaftLog, held, reserved};

const SPACING: u64 = 4096;

/// A log of entries 0..`len` in term 1, closed.
async fn log_of(dir: &Path, len: u64) {
    log_in_terms(dir, &vec![1; len as usize]).await;
}

/// A log whose entry at index `i` is in term `terms[i]`, closed.
async fn log_in_terms(dir: &Path, terms: &[u64]) {
    let log = super::frame_open(dir, "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    let entries: Vec<_> = (0..)
        .zip(terms)
        .map(|(index, term)| normal(*term, index, "base"))
        .collect();
    append_flushed(&mut raft, &entries).await;
    raft.frame_store().close().await.expect("close");
}

/// Epoch 1 from a base ending at (1, 4), first index 8.
fn start(role: Role) -> Start {
    Start {
        epoch: EpochFile {
            incarnation: 1,
            bases: vec![EpochBase {
                base_last: Some(EpochLogId {
                    index: 4,
                    epoch: 0,
                    term: 1,
                }),
                first_index: 8,
                first_offset: None,
                lost_end: None,
            }],
        },
        role,
        base_terms: vec![(0, 1)],
        accept_loss: AcceptLoss::assumed(false),
        kept: None,
        floor: None,
        meta: Bytes::from_static(b"meta"),
        data: Bytes::from_static(b"data"),
    }
}

/// A started voter reads as its base, is reserved through the gap, has its
/// commit saved at the gap's end, and its log's next entry is the first index.
#[tokio::test]
async fn a_started_voter_keeps_its_base_and_appends_at_the_first_index() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 5).await;
    start_copy(dir.path(), &start(Role::Voter), &config())
        .await
        .expect("start");

    assert!(!building(dir.path()).expect("marker"));
    assert!(reserved::load(dir.path()).expect("reserved") >= Some(Index::new(7)));
    let (commit, _) = crate::raft_log::frame_store::saved_committed(dir.path()).expect("commit");
    assert_eq!(commit, Index::new(8));
    let read = read_copy(dir.path(), SPACING, &BTreeSet::from([4])).expect("read");
    assert_eq!(
        read.last,
        Some(LogPoint {
            term: 1,
            index: Index::new(4)
        })
    );
    assert_eq!(read.committed, Some(7));

    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    let state = raft.get_log_state().await.expect("state");
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 7)));
    assert_eq!(state.last_log_id, Some(log_id(1, 7)));
    raft.frame_store().close().await.expect("close");
}

/// A voter holding uncommitted records past the base cuts them and starts.
#[tokio::test]
async fn a_voter_past_its_base_is_cut_back_to_it() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 7).await;
    start_copy(dir.path(), &start(Role::Voter), &config())
        .await
        .expect("start");
    let read = read_copy(dir.path(), SPACING, &BTreeSet::from([4])).expect("read");
    assert_eq!(
        read.last,
        Some(LogPoint {
            term: 1,
            index: Index::new(4)
        })
    );
    assert_eq!(
        held::read(dir.path(), "t", SPACING)
            .expect("held")
            .last_record
            .map(|(index, _)| index),
        Some(Index::new(4))
    );
}

/// A voter whose saved commit covers records past the base cuts them only
/// in a re-form that accepts the loss.
#[tokio::test]
async fn a_voter_cuts_committed_records_past_its_base_only_on_accepted_loss() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 7).await;
    crate::raft_log::frame_store::store_committed(dir.path(), Index::new(7), 2).expect("commit");
    start_copy(dir.path(), &start(Role::Voter), &config())
        .await
        .expect_err("would cut acked records");
    assert_eq!(
        held::read(dir.path(), "t", SPACING)
            .expect("held")
            .last_record
            .map(|(index, _)| index),
        Some(Index::new(6))
    );

    let mut lossy = start(Role::Voter);
    lossy.accept_loss = AcceptLoss::assumed(true);
    start_copy(dir.path(), &lossy, &config())
        .await
        .expect("start");
    let read = read_copy(dir.path(), SPACING, &BTreeSet::from([4])).expect("read");
    assert_eq!(
        read.last,
        Some(LogPoint {
            term: 1,
            index: Index::new(4)
        })
    );
}

/// A voter starting from a kept directory gets its records in place of its
/// own, cut to the base, and the kept directory is left as it was.
#[tokio::test]
async fn a_voter_starts_from_a_kept_copy() {
    let kept = tempfile::tempdir().expect("kept");
    log_of(kept.path(), 7).await;
    let before = read_copy(kept.path(), SPACING, &BTreeSet::from([6])).expect("read");
    let dir = tempfile::tempdir().expect("dir");
    log_in_terms(dir.path(), &[3, 3]).await;
    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect("start");

    let read = read_copy(dir.path(), SPACING, &BTreeSet::from([0, 4])).expect("read");
    assert_eq!(
        read.last,
        Some(LogPoint {
            term: 1,
            index: Index::new(4)
        })
    );
    assert_eq!(read.terms[&0], Some(1));
    assert_eq!(
        read_copy(kept.path(), SPACING, &BTreeSet::from([6])).expect("read"),
        before
    );
    assert!(std::fs::read_dir(dir.path()).expect("ls").all(|entry| {
        !entry
            .expect("entry")
            .file_name()
            .to_string_lossy()
            .ends_with(".copying")
    }));
}

/// A start that carries a kept copy's keyring holds the shard's slot lock
/// only around the carry, so its own open of the keyring after it does not
/// wait on itself.
#[test]
fn a_start_that_carries_a_kept_keyring_does_not_deadlock() {
    use crate::encryption::{Keyring, KeyringSource, Keyrings, TenantKeys};
    use felix_keys::{HybridPrivateKey, KeyId};
    use std::sync::Arc;

    struct OneKey(Arc<HybridPrivateKey>);
    impl TenantKeys for OneKey {
        fn current(&self, _: &str) -> Option<Arc<HybridPrivateKey>> {
            Some(Arc::clone(&self.0))
        }
        fn by_id(&self, _: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>> {
            (id == self.0.public_key().id()).then(|| Arc::clone(&self.0))
        }
    }

    let key = Arc::new(HybridPrivateKey::generate().expect("key"));
    let keyed = LogConfig {
        keyrings: Some(Keyrings::new(KeyringSource::new(
            "cluster",
            Arc::new(OneKey(key)),
        ))),
        tenant: Some(Arc::from("t")),
        ..config()
    };
    let root = tempfile::tempdir().expect("root");
    let dir = root.path().join("orders");
    let kept = root.path().join(".kept/orders.0000000000000001");
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let started = runtime.block_on(async {
            log_of(&kept, 7).await;
            drop(keyed.keyed_in(&kept).expect("the kept copy's keyring"));
            log_in_terms(&dir, &[3, 3]).await;
            let mut from_kept = start(Role::Voter);
            from_kept.kept = Some(kept.clone());
            start_copy(&dir, &from_kept, &keyed).await
        });
        let ids = (
            Keyring::load(&kept)
                .ok()
                .flatten()
                .map(|keyring| keyring.id()),
            Keyring::load(&dir)
                .ok()
                .flatten()
                .map(|keyring| keyring.id()),
        );
        let _ = tx.send((started.map_err(|err| err.to_string()), ids));
    });
    let (started, (theirs, ours)) = rx
        .recv_timeout(std::time::Duration::from_secs(60))
        .expect("the start finished");
    started.expect("start");
    assert!(theirs.is_some());
    assert_eq!(ours, theirs);
}

/// A kept learner that adopted a base and never installed over it is no
/// source of records: the start is refused and the voter's own log stays.
/// One whose install landed holds a purged id and is copied as any other.
#[tokio::test]
async fn a_voter_never_starts_from_a_kept_adopted_base() {
    let kept = tempfile::tempdir().expect("kept");
    log_of(kept.path(), 5).await;
    crate::raft_log::adopted::store(kept.path()).expect("mark");
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 5).await;
    let own = held::read(dir.path(), "t", SPACING).expect("read");
    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    let err = start_copy(dir.path(), &from_kept, &config())
        .await
        .expect_err("an adopted base is no source");
    assert!(err.to_string().contains("adopted base"), "{err}");
    assert_eq!(held::read(dir.path(), "t", SPACING).expect("read"), own);

    crate::raft_log::store_purged(kept.path(), Index::new(4), 2, 5, false).expect("purged");
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect("an installed base is copied");
}

/// Whether `dir` holds no file copied in and left unrenamed.
fn no_temporaries(dir: &Path) -> bool {
    std::fs::read_dir(dir).expect("ls").all(|entry| {
        !entry
            .expect("entry")
            .file_name()
            .to_string_lossy()
            .ends_with(".copying")
    })
}

/// Save a tombstone naming `producer`'s batch `sequence` in the log in
/// `dir`, as an install or a purge leaves it: in no record.
async fn forget(dir: &Path, producer: u64, sequence: u64) {
    let log = super::frame_open(dir, "t/ns/raft/0").expect("open");
    let base = log.base_offset();
    log.remember_forgotten_producers(
        base,
        crate::disk_log::ForgottenProducers::of([(producer, sequence)]),
    )
    .await
    .expect("remember");
    log.close().await.expect("close");
}

/// A voter rebuilt from a kept copy refuses what the kept log forgot and
/// nothing its own old log did: the fold's cuts and the new epoch's
/// re-send answers come from these. The kept log's floor comes too.
#[tokio::test]
async fn a_voter_from_a_kept_copy_carries_its_forgotten_batches_and_floor() {
    use crate::disk_log::ProducerSequence;
    use crate::disk_log::carried_floor::{self, CarriedFloor};

    let kept = tempfile::tempdir().expect("kept");
    log_of(kept.path(), 7).await;
    forget(kept.path(), 9, 0).await;
    let floor = CarriedFloor {
        offset: 2,
        floor: 2,
        headers: Bytes::from_static(b"kept"),
    };
    carried_floor::raise(kept.path(), None, floor.clone()).expect("floor");
    let dir = tempfile::tempdir().expect("dir");
    log_in_terms(dir.path(), &[3, 3]).await;
    forget(dir.path(), 7, 5).await;
    carried_floor::raise(
        dir.path(),
        None,
        CarriedFloor {
            offset: 1,
            floor: 1,
            headers: Bytes::from_static(b"own"),
        },
    )
    .expect("own floor");

    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect("start");

    assert_eq!(
        carried_floor::load(dir.path(), None).expect("load"),
        Some(floor)
    );
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let forgotten = log.forgotten_producers_from(8).await.expect("forgotten");
    assert_eq!(
        forgotten.sequence(9),
        Some(0),
        "the kept log's forgotten producer is not carried"
    );
    assert_eq!(
        forgotten.sequence(7),
        None,
        "the voter's own forgotten producer is carried"
    );
    assert_eq!(
        log.producer_sequence(9, 0),
        ProducerSequence::Retired,
        "a re-send of the kept log's forgotten producer is not refused"
    );
    assert_eq!(log.producer_sequence(7, 5), ProducerSequence::Unknown);
    log.close().await.expect("close");
}

/// A kept copy that forgot nothing and kept no floor leaves the voter
/// none: its own old log's are not the new log's.
#[tokio::test]
async fn a_voter_from_a_kept_copy_drops_its_own_forgotten_batches_and_floor() {
    use crate::disk_log::carried_floor::{self, CarriedFloor};

    let kept = tempfile::tempdir().expect("kept");
    log_of(kept.path(), 7).await;
    let dir = tempfile::tempdir().expect("dir");
    log_in_terms(dir.path(), &[3, 3]).await;
    forget(dir.path(), 7, 5).await;
    carried_floor::raise(
        dir.path(),
        None,
        CarriedFloor {
            offset: 1,
            floor: 1,
            headers: Bytes::from_static(b"own"),
        },
    )
    .expect("own floor");

    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect("start");

    assert_eq!(carried_floor::load(dir.path(), None).expect("load"), None);
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let forgotten = log.forgotten_producers_from(8).await.expect("forgotten");
    assert!(
        forgotten.is_empty(),
        "the voter's own forgotten producers are carried: {forgotten:?}"
    );
    log.close().await.expect("close");
}

/// An emptied learner drops its own forgotten batches and floor, as a voter
/// rebuilt from a kept copy does: a re-send from a producer only its old
/// log forgot is taken alike on both, not refused on the learner alone. Its
/// forgotten producers arrive with the snapshot it installs.
#[tokio::test]
async fn an_emptied_learner_drops_its_forgotten_batches_and_floor() {
    use crate::disk_log::ProducerSequence;
    use crate::disk_log::carried_floor::{self, CarriedFloor};

    let kept = tempfile::tempdir().expect("kept");
    log_of(kept.path(), 7).await;
    let voter = tempfile::tempdir().expect("voter");
    log_of(voter.path(), 7).await;
    forget(voter.path(), 7, 5).await;
    let learner = tempfile::tempdir().expect("learner");
    log_of(learner.path(), 7).await;
    forget(learner.path(), 7, 5).await;
    for dir in [voter.path(), learner.path()] {
        carried_floor::raise(
            dir,
            None,
            CarriedFloor {
                offset: 1,
                floor: 1,
                headers: Bytes::from_static(b"own"),
            },
        )
        .expect("own floor");
    }

    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    start_copy(voter.path(), &from_kept, &config())
        .await
        .expect("voter start");
    start_copy(learner.path(), &start(Role::Learner), &config())
        .await
        .expect("learner start");

    for (name, dir) in [("voter", voter.path()), ("learner", learner.path())] {
        assert_eq!(
            carried_floor::load(dir, None).expect("load"),
            None,
            "the {name} kept its own floor"
        );
        let log = super::frame_open(dir, "t/ns/raft/0").expect("open");
        assert_eq!(
            log.producer_sequence(7, 5),
            ProducerSequence::Unknown,
            "the {name} refuses a re-send its own old log forgot"
        );
        let forgotten = log
            .forgotten_producers_from(log.base_offset())
            .await
            .expect("forgotten");
        assert!(
            forgotten.is_empty(),
            "the {name} carries its own forgotten producers: {forgotten:?}"
        );
        log.close().await.expect("close");
    }
}

/// A kept directory that does not end in the base's term at the base's
/// last index is not the base, and the start refuses.
#[tokio::test]
async fn a_voter_whose_log_ends_in_another_term_is_refused() {
    let kept = tempfile::tempdir().expect("kept");
    log_in_terms(kept.path(), &[1, 1, 1, 1, 2]).await;
    let dir = tempfile::tempdir().expect("dir");
    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect_err("not the base");
    assert!(building(dir.path()).expect("marker"));
}

/// The kept directory's saved commit is the claim checked: one covering
/// records past the base refuses without an accepted loss.
#[tokio::test]
async fn a_kept_copy_committed_past_the_base_is_refused_without_accepted_loss() {
    let kept = tempfile::tempdir().expect("kept");
    log_of(kept.path(), 7).await;
    crate::raft_log::frame_store::store_committed(kept.path(), Index::new(7), 2).expect("commit");
    let dir = tempfile::tempdir().expect("dir");
    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect_err("would cut acked records");
    from_kept.accept_loss = AcceptLoss::assumed(true);
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect("start");
}

/// The refusal names the commit that refused: the kept copy's, not the
/// voter's own commit at the first index, which covers no record of its own.
#[tokio::test]
async fn a_kept_copy_refusal_names_the_kept_commit() {
    let kept = tempfile::tempdir().expect("kept");
    log_of(kept.path(), 7).await;
    crate::raft_log::frame_store::store_committed(kept.path(), Index::new(7), 2).expect("commit");
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 5).await;
    crate::raft_log::frame_store::store_committed(dir.path(), Index::new(8), 2).expect("commit");
    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    let err = start_copy(dir.path(), &from_kept, &config())
        .await
        .expect_err("would cut acked records");
    assert!(err.to_string().contains("committed through 6 "), "{err}");
}

/// A plan that needs the loss accepted starts only when the operator
/// accepted it; one that does not never lowers a commit.
#[test]
fn accept_loss_needs_the_operator_for_a_lossy_plan() {
    let plan = |marked: bool, cut_by_vote: bool| crate::raft_copy::ReformPlan::<&str> {
        epoch: 1,
        base_last: None,
        source: ("a", crate::raft_copy::Source::Current),
        voters: Vec::new(),
        learners: Vec::new(),
        first_index: 0,
        first_offset: 0,
        lost_end: None,
        offset_gap: None,
        top: (0, 0),
        marked: marked.then_some(crate::raft_copy::Marked::Unknown(
            crate::raft_copy::VoterSource::Seed,
        )),
        cut_by_vote,
        floor: None,
    };
    for (marked, cut) in [(true, false), (false, true)] {
        assert_eq!(
            AcceptLoss::of(&plan(marked, cut), false),
            Err(crate::raft_copy::LossNotAccepted)
        );
        assert_eq!(
            AcceptLoss::of(&plan(marked, cut), true),
            Ok(AcceptLoss::assumed(true))
        );
    }
    for accepted in [false, true] {
        assert_eq!(
            AcceptLoss::of(&plan(false, false), accepted),
            Ok(AcceptLoss::assumed(false))
        );
    }
}

/// A plan does not read a copy whose start did not finish.
#[tokio::test]
async fn a_half_built_copy_is_not_read_by_a_plan() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 7).await;
    crate::raft_log::state_file::store(dir.path(), crate::raft_copy::start::BUILDING, &[])
        .expect("marker");
    read_copy(dir.path(), SPACING, &BTreeSet::new()).expect_err("half built");
}

/// A learner with records past the base empties its log; it catches up by
/// snapshot.
#[tokio::test]
async fn a_learner_past_the_base_empties_its_log() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 7).await;
    let segment = |dir: &Path| {
        std::fs::read_dir(dir)
            .expect("dir")
            .map(|entry| entry.expect("entry").path())
            .find(|path| path.extension().is_some_and(|ext| ext == "frames"))
    };
    let first_segment = segment(dir.path()).expect("a segment");
    // Left by a copy from a kept directory that a cut stopped.
    std::fs::write(dir.path().join("9.copying"), b"partial").expect("stray");
    start_copy(dir.path(), &start(Role::Learner), &config())
        .await
        .expect("start");

    let read = read_copy(dir.path(), SPACING, &BTreeSet::new()).expect("read");
    assert_eq!((read.last, read.purged), (None, None));
    assert!(!first_segment.exists(), "the old segment is gone");
    assert!(no_temporaries(dir.path()));
    assert_eq!(read.epoch, Some(start(Role::Learner).epoch));
    assert!(reserved::load(dir.path()).expect("reserved") >= Some(Index::new(7)));
    super::frame_open(dir.path(), "t/ns/raft/0")
        .expect("an emptied learner opens")
        .close()
        .await
        .expect("close");
}

/// A learner within the base keeps what it holds.
#[tokio::test]
async fn a_learner_within_the_base_keeps_its_prefix() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 3).await;
    start_copy(dir.path(), &start(Role::Learner), &config())
        .await
        .expect("start");
    let read = read_copy(dir.path(), SPACING, &BTreeSet::new()).expect("read");
    assert_eq!(
        read.last,
        Some(LogPoint {
            term: 1,
            index: Index::new(2)
        })
    );
}

/// #2640: the check before the marker goes refuses a copy without a
/// reservation through the gap, or a voter whose saved commit is below the
/// base's end.
#[tokio::test]
async fn the_start_check_refuses_a_missing_reservation_or_a_low_commit() {
    let dir = tempfile::tempdir().expect("dir");
    let voter = start(Role::Voter);
    crate::raft_copy::start::check_started(dir.path(), &voter).expect_err("no reservation");
    reserved::store(dir.path(), Index::new(7)).expect("reserve");
    crate::raft_copy::start::check_started(dir.path(), &voter).expect_err("no commit");
    crate::raft_log::frame_store::store_committed(dir.path(), Index::new(5), 2).expect("commit");
    crate::raft_copy::start::check_started(dir.path(), &voter).expect("both kept");
}

/// The copies the power-cut test starts: a voter at its base, a learner
/// past it, a voter cut back to it, and a voter rebuilt from a kept copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Case {
    Voter,
    Learner,
    VoterPast,
    VoterFromKept,
}

/// Lay out `case` in `dir`, and return its start.
async fn set_up(case: Case, dir: &Path, kept: &Path) -> Start {
    match case {
        Case::Voter => log_of(dir, 5).await,
        Case::Learner | Case::VoterPast => log_of(dir, 7).await,
        Case::VoterFromKept => {
            log_in_terms(dir, &[3, 3]).await;
            if std::fs::read_dir(kept).expect("ls").next().is_none() {
                log_of(kept, 7).await;
            }
        }
    }
    let mut start = start(if case == Case::Learner {
        Role::Learner
    } else {
        Role::Voter
    });
    if case == Case::VoterFromKept {
        start.kept = Some(kept.to_path_buf());
    }
    start
}

/// A power cut at any step leaves the marker, so the copy does not open, and
/// running the start again finishes it as an uncut run would.
#[tokio::test]
async fn a_start_cut_at_any_step_does_not_open_and_finishes_when_run_again() {
    for case in [
        Case::Voter,
        Case::Learner,
        Case::VoterPast,
        Case::VoterFromKept,
    ] {
        let kept = tempfile::tempdir().expect("kept");
        let whole = tempfile::tempdir().expect("dir");
        let started = set_up(case, whole.path(), kept.path()).await;
        start_copy(whole.path(), &started, &config())
            .await
            .expect("start");
        let want = read_copy(whole.path(), SPACING, &BTreeSet::from([0, 4])).expect("read");

        let mut cut_at = 0;
        loop {
            let root = Root::new();
            let dir = root.shard_dir();
            std::fs::create_dir_all(&dir).expect("dir");
            let started = set_up(case, &dir, kept.path()).await;
            crash_point::watch(&dir, Some(cut_at));
            let cut = start_copy(&dir, &started, &config()).await;
            crash_point::unwatch(&dir);
            if cut.is_ok() {
                break;
            }
            // Cut before the marker is written: nothing else is either.
            if !building(&dir).expect("marker") {
                assert_eq!(
                    crate::raft_copy::epoch_file::load(&dir).expect("epoch"),
                    None
                );
                start_copy(&dir, &started, &config())
                    .await
                    .expect("run again");
                cut_at += 1;
                continue;
            }
            let refused = root
                .open()
                .open_copy("orders/0", &dir, "t/ns/orders/0", config())
                .await;
            assert!(refused.is_err(), "{case:?} cut at {cut_at} opened");
            // A survey answers a start from this, and is not asked again.
            assert!(
                !crate::raft_copy::started_in(&dir, 1).expect("started"),
                "{case:?} cut at {cut_at} reads as started"
            );
            read_copy(&dir, SPACING, &BTreeSet::new()).expect_err("a plan reads a half-built copy");

            start_copy(&dir, &started, &config())
                .await
                .expect("run again");
            let mut got = read_copy(&dir, SPACING, &BTreeSet::from([0, 4])).expect("read");
            got.path = want.path.clone();
            assert_eq!(got, want, "{case:?} cut at {cut_at}");
            assert!(crate::raft_copy::started_in(&dir, 1).expect("started"));
            assert!(no_temporaries(&dir), "{case:?} cut at {cut_at}");
            cut_at += 1;
        }
        assert!(cut_at > 3, "{case:?}: only {cut_at} steps");
    }
}

/// #2640: a copy that never took a reservation is reserved through the gap
/// before it starts.
#[tokio::test]
async fn a_start_reserves_through_the_gap() {
    let dir = tempfile::tempdir().expect("dir");
    start_copy(dir.path(), &start(Role::Learner), &config())
        .await
        .expect("start");
    assert_eq!(
        reserved::load(dir.path()).expect("reserved"),
        Some(Index::new(7))
    );
}

/// A base whose term changes from 1 to 2 at index 2, ending at (2, 4).
fn two_term_learner() -> Start {
    let mut start = start(Role::Learner);
    start.base_terms = vec![(0, 1), (2, 2)];
    start.epoch.bases[0].base_last = Some(EpochLogId {
        index: 4,
        epoch: 0,
        term: 2,
    });
    start
}

/// A learner within the base keeps its prefix only where its terms are the
/// base's: one that holds a different entry at an index the base has is
/// emptied, so no two members hold different entries at one index.
#[tokio::test]
async fn a_learner_whose_terms_differ_from_the_base_is_emptied() {
    let same = tempfile::tempdir().expect("dir");
    log_in_terms(same.path(), &[1, 1, 2, 2]).await;
    start_copy(same.path(), &two_term_learner(), &config())
        .await
        .expect("start");
    let read = read_copy(same.path(), SPACING, &BTreeSet::new()).expect("read");
    assert_eq!(
        read.last,
        Some(LogPoint {
            term: 2,
            index: Index::new(3)
        })
    );

    for terms in [&[1, 1, 1, 1][..], &[1, 1, 1, 2], &[1, 2], &[2]] {
        let dir = tempfile::tempdir().expect("dir");
        log_in_terms(dir.path(), terms).await;
        start_copy(dir.path(), &two_term_learner(), &config())
            .await
            .expect("start");
        let read = read_copy(dir.path(), SPACING, &BTreeSet::new()).expect("read");
        assert_eq!((read.last, read.purged), (None, None), "{terms:?}");
    }
}

/// An emptied learner keeps no saved commit, including when the start was
/// cut right after the emptying and runs again.
#[tokio::test]
async fn an_emptied_learner_claims_no_commit() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 7).await;
    crate::raft_log::frame_store::store_committed(dir.path(), Index::new(6), 2).expect("commit");
    start_copy(dir.path(), &start(Role::Learner), &config())
        .await
        .expect("start");
    assert_eq!(
        crate::raft_log::frame_store::saved_committed(dir.path())
            .expect("commit")
            .0,
        Index::new(0)
    );

    let dir = tempfile::tempdir().expect("dir");
    crate::raft_log::frame_store::store_committed(dir.path(), Index::new(6), 2).expect("commit");
    start_copy(dir.path(), &start(Role::Learner), &config())
        .await
        .expect("start");
    assert_eq!(
        crate::raft_log::frame_store::saved_committed(dir.path())
            .expect("commit")
            .0,
        Index::new(0)
    );
    assert!(!dir.path().join("replica").exists(), "record state written");
}

/// A voter's saved commit past the first index is lowered only by a re-form
/// that accepts the loss; otherwise the start refuses and changes nothing
/// the vouch rule reads.
#[tokio::test]
async fn a_voter_commit_past_the_first_index_is_lowered_only_on_accepted_loss() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 5).await;
    crate::raft_log::frame_store::store_committed(dir.path(), Index::new(9), 2).expect("commit");
    start_copy(dir.path(), &start(Role::Voter), &config())
        .await
        .expect_err("would lower the commit");
    assert_eq!(
        crate::raft_log::frame_store::saved_committed(dir.path())
            .expect("commit")
            .0,
        Index::new(9)
    );
    assert!(building(dir.path()).expect("marker"));

    let mut lossy = start(Role::Voter);
    lossy.accept_loss = AcceptLoss::assumed(true);
    start_copy(dir.path(), &lossy, &config())
        .await
        .expect("start");
    assert_eq!(
        crate::raft_log::frame_store::saved_committed(dir.path())
            .expect("commit")
            .0,
        Index::new(8)
    );
}

/// A learner holding records in a gap an earlier re-form left is emptied,
/// though each record's term matches the stretch around it.
#[tokio::test]
async fn a_learner_with_records_in_an_earlier_gap_is_emptied() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 7).await;
    let mut later = start(Role::Learner);
    // Epoch 1 kept 0..=2 and left a gap through 7; epoch 2's base ends at 8.
    later.epoch.bases = vec![
        EpochBase {
            base_last: Some(EpochLogId {
                index: 2,
                epoch: 0,
                term: 1,
            }),
            first_index: 8,
            first_offset: None,
            lost_end: None,
        },
        EpochBase {
            base_last: Some(EpochLogId {
                index: 8,
                epoch: 1,
                term: 1,
            }),
            first_index: 9,
            first_offset: None,
            lost_end: None,
        },
    ];
    start_copy(dir.path(), &later, &config())
        .await
        .expect("start");
    let read = read_copy(dir.path(), SPACING, &BTreeSet::new()).expect("read");
    assert_eq!((read.last, read.purged), (None, None));
}

/// A kept directory that is gone fails the start before the voter's own
/// log is touched.
#[tokio::test]
async fn a_missing_kept_copy_leaves_the_voter_log_alone() {
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 7).await;
    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(dir.path().join("gone"));
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect_err("no kept copy");
    let last = held::read(dir.path(), "t", SPACING)
        .expect("held")
        .last_record;
    assert_eq!(last.map(|(index, _)| index), Some(Index::new(6)));
}

/// A voter rebuilt from a kept copy whose own log is committed past the
/// base needs an accepted loss too: its own log is replaced.
#[tokio::test]
async fn a_voters_own_commit_past_the_base_counts_when_rebuilt_from_a_kept_copy() {
    let kept = tempfile::tempdir().expect("kept");
    log_of(kept.path(), 5).await;
    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 7).await;
    crate::raft_log::frame_store::store_committed(dir.path(), Index::new(7), 2).expect("commit");
    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect_err("would cut acked records");
    from_kept.accept_loss = AcceptLoss::assumed(true);
    start_copy(dir.path(), &from_kept, &config())
        .await
        .expect("start");
}

/// #2602 (ReformKeepsOwnFloor): this copy kept floor 3, another copy read
/// by the plan floor 5. The new epoch refuses every read below 5, with the
/// trim headers of the copy that held it.
#[tokio::test]
async fn a_started_copy_keeps_the_highest_floor_read() {
    use crate::disk_log::carried_floor::{self, CarriedFloor};
    use crate::log::{AppendOnlyLog, ReadRange};

    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 5).await;
    let own = CarriedFloor {
        offset: 3,
        floor: 3,
        headers: Bytes::from_static(b"three"),
    };
    carried_floor::raise(dir.path(), None, own).expect("own floor");
    let highest = CarriedFloor {
        offset: 6,
        floor: 5,
        headers: Bytes::from_static(b"five"),
    };
    let started = Start {
        floor: Some(highest.clone()),
        ..start(Role::Voter)
    };
    start_copy(dir.path(), &started, &config())
        .await
        .expect("start");

    assert_eq!(
        carried_floor::load(dir.path(), None).expect("load"),
        Some(highest)
    );
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    for below in [0, 3, 4] {
        match log
            .read_range(ReadRange {
                start: below,
                max_bytes: usize::MAX,
            })
            .await
        {
            Err(crate::StorageError::Trimmed {
                oldest,
                trim_headers,
                ..
            }) => {
                assert_eq!(oldest, 5, "read at {below}");
                assert_eq!(trim_headers.as_deref(), Some(&b"five"[..]));
            }
            other => panic!("read at {below} below floor 5: {other:?}"),
        }
    }
    log.close().await.expect("close");
}

/// #2602: a start made from a plan carries the plan's floor, so the re-form
/// driver cannot start a copy that serves reads below it.
#[test]
fn a_start_from_a_plan_carries_its_floor() {
    let floor = crate::disk_log::CarriedFloor {
        offset: 6,
        floor: 5,
        headers: Bytes::from_static(b"five"),
    };
    let plan = crate::raft_copy::ReformPlan::<&str> {
        epoch: 1,
        base_last: None,
        source: ("a", crate::raft_copy::Source::Current),
        voters: Vec::new(),
        learners: Vec::new(),
        first_index: 7,
        first_offset: 7,
        lost_end: None,
        offset_gap: None,
        top: (0, 0),
        marked: None,
        cut_by_vote: false,
        floor: Some(floor.clone()),
    };
    let base = start(Role::Voter);
    let copy = crate::raft_copy::CopyStart {
        epoch: base.epoch.clone(),
        role: base.role,
        base_terms: base.base_terms.clone(),
        kept: None,
        meta: base.meta.clone(),
        data: base.data.clone(),
    };
    let started = Start::of(&plan, false, copy).expect("start");
    assert_eq!(started.floor, Some(floor));
    assert_eq!(started.accept_loss, AcceptLoss::assumed(false));
}

/// What a fold saw in the voter's directory when the start ran it.
#[derive(Default)]
struct Seen(parking_lot::Mutex<Option<Option<crate::raft_log::StoredSnapshot>>>);

impl crate::raft_copy::GapFold for Seen {
    fn fold<'a>(
        &'a self,
        dir: &'a Path,
        _log: &'a crate::raft_log::FrameStore,
        _base: Option<LogPoint>,
        gap_end: LogPoint,
        _first_offset: Option<u64>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = std::io::Result<crate::raft_log::StoredSnapshot>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            *self.0.lock() = Some(crate::raft_log::snapshot::read(dir, None)?);
            Ok(crate::raft_log::StoredSnapshot {
                last: Some(crate::raft_log::SnapshotId {
                    term: gap_end.term,
                    index: gap_end.index,
                }),
                meta: bytes::Bytes::new(),
                data: bytes::Bytes::from_static(b"folded"),
            })
        })
    }
}

/// A voter rebuilt from a kept copy folds from the kept copy's snapshot,
/// which its log may be purged below, and stores the fold at the gap's end.
#[tokio::test]
async fn a_voter_from_a_kept_copy_folds_from_its_snapshot() {
    let kept = tempfile::tempdir().expect("kept");
    log_of(kept.path(), 7).await;
    let snapshot = crate::raft_log::StoredSnapshot {
        last: Some(crate::raft_log::SnapshotId {
            term: 1,
            index: Index::new(2),
        }),
        meta: bytes::Bytes::from_static(b"meta"),
        data: bytes::Bytes::from_static(b"kept state"),
    };
    crate::raft_log::snapshot::store_in(kept.path(), None, &snapshot).expect("snapshot");
    let dir = tempfile::tempdir().expect("dir");
    log_in_terms(dir.path(), &[3, 3]).await;
    let mut from_kept = start(Role::Voter);
    from_kept.kept = Some(kept.path().to_path_buf());
    let seen = Seen::default();
    let lock = crate::disk_log::dir_lock::DirLock::take(dir.path()).expect("lock");
    crate::raft_copy::start::start_with(dir.path(), &from_kept, &config(), Some(&seen), None, lock)
        .await
        .expect("start");

    assert_eq!(seen.0.lock().clone(), Some(Some(snapshot)));
    let stored = crate::raft_log::snapshot::read(dir.path(), None)
        .expect("read")
        .expect("a snapshot");
    assert_eq!(stored.data.as_ref(), b"folded");
}

/// A re-formed voter whose first append opened its gap and died before the
/// record landed, then a second re-form over the same base: the empty gap
/// goes at the start, and the second epoch's first append keeps every base
/// record below its own gap.
#[tokio::test]
async fn a_second_re_form_after_a_crash_in_the_first_append_keeps_the_base() {
    use crate::log::{AppendOnlyLog, ReadRange};

    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 5).await;
    let first = start(Role::Voter);
    start_copy(dir.path(), &first, &config())
        .await
        .expect("first start");
    // The first append's gap, and the crash before its record.
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    log.open_gap(Index::new(8), 8).await.expect("gap");
    super::spare_built(&log).await;
    // Close, not drop: the lock is let go when close returns, not before.
    log.close().await.expect("close");

    let mut second = first.clone();
    second.epoch.incarnation = 2;
    second.epoch.bases.push(EpochBase {
        base_last: Some(EpochLogId {
            index: 4,
            epoch: 0,
            term: 1,
        }),
        first_index: 16,
        first_offset: None,
        lost_end: None,
    });
    start_copy(dir.path(), &second, &config())
        .await
        .expect("second start");

    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    append_flushed(&mut raft, &[normal(2, 16, "next")]).await;
    let offsets: Vec<u64> = raft
        .frame_store()
        .read_range(ReadRange {
            start: 0,
            max_bytes: usize::MAX,
        })
        .await
        .expect("read")
        .records
        .iter()
        .map(|record| record.offset)
        .collect();
    assert_eq!(offsets, [0, 1, 2, 3, 4, 16]);
    raft.frame_store().close().await.expect("close");
}

/// A read crosses a re-form's gap, however wide, and a read that starts
/// past it finds the entry by its offset.
#[tokio::test]
async fn a_read_crosses_a_wide_re_form_gap() {
    use crate::log::{AppendOnlyLog, ReadRange};

    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 5).await;
    let mut first = start(Role::Voter);
    first.epoch.bases[0].first_index = 500;
    start_copy(dir.path(), &first, &config())
        .await
        .expect("first start");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    log.open_gap(Index::new(500), 500).await.expect("gap");
    super::spare_built(&log).await;
    // Close, not drop: the lock is let go when close returns, not before.
    log.close().await.expect("close");

    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    append_flushed(&mut raft, &[normal(2, 500, "next")]).await;
    let read = |start| {
        raft.frame_store().read_range(ReadRange {
            start,
            max_bytes: usize::MAX,
        })
    };
    let offsets = |page: crate::log::ReadPage| -> Vec<u64> {
        page.records.iter().map(|record| record.offset).collect()
    };
    assert_eq!(offsets(read(0).await.expect("read")), [0, 1, 2, 3, 4, 500]);
    assert_eq!(offsets(read(500).await.expect("read")), [500]);
    assert_eq!(offsets(read(3).await.expect("read")), [3, 4, 500]);
    raft.frame_store().close().await.expect("close");
}

/// After a second re-form, whose purged id sits past the first epoch's
/// entries, a read still crosses the first gap to them: they are the
/// stream's records, held below the purged id.
#[tokio::test]
async fn a_read_crosses_an_earlier_gap_below_a_later_purged_id() {
    use crate::log::{AppendOnlyLog, ReadRange};
    use crate::raft_copy::epoch_file::EpochLogId;

    let dir = tempfile::tempdir().expect("dir");
    log_of(dir.path(), 5).await;
    let first = start(Role::Voter);
    start_copy(dir.path(), &first, &config())
        .await
        .expect("first start");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    log.open_gap(Index::new(8), 8).await.expect("gap");
    super::spare_built(&log).await;
    // Close, not drop: the lock is let go when close returns, not before.
    log.close().await.expect("close");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    append_flushed(&mut raft, &[normal(2, 8, "six"), normal(2, 9, "seven")]).await;
    raft.frame_store().close().await.expect("close");
    drop(raft);

    let mut second = first.clone();
    second.epoch.incarnation = 2;
    second.epoch.bases.push(EpochBase {
        base_last: Some(EpochLogId {
            index: 9,
            epoch: 1,
            term: 2,
        }),
        first_index: 16,
        first_offset: None,
        lost_end: None,
    });
    start_copy(dir.path(), &second, &config())
        .await
        .expect("second start");

    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let read = |start| {
        log.read_range(ReadRange {
            start,
            max_bytes: usize::MAX,
        })
    };
    let offsets = |page: crate::log::ReadPage| -> Vec<u64> {
        page.records.iter().map(|record| record.offset).collect()
    };
    assert_eq!(offsets(read(0).await.expect("read")), [0, 1, 2, 3, 4, 8, 9]);
    assert_eq!(offsets(read(6).await.expect("read")), [8, 9]);
    log.close().await.expect("close");
}

/// A learner's pulled base goes in when its copy opens: a finished staging
/// log is adopted, an adoption a crash cut is rolled forward, and an
/// unfinished staging log is dropped. No open sees a half-adopted copy.
#[tokio::test]
async fn an_open_adopts_a_staged_base_or_rolls_its_adoption_forward() {
    use crate::raft_copy::epoch_file::EpochLogId;
    use crate::raft_copy::staging::{STAGING_DIR, Staging};

    let last = EpochLogId {
        index: 4,
        epoch: 0,
        term: 1,
    };
    let entries: Vec<_> = (0..=4).map(|index| normal(1, index, "base")).collect();
    for (case, held) in [("finished", 5), ("cut", 5), ("unfinished", 0)] {
        let root = Root::new();
        let dir = root.shard_dir();
        std::fs::create_dir_all(&dir).expect("dir");
        let opened = root
            .open()
            .open_copy("orders/0", &dir, "t/ns/orders/0", config())
            .await
            .expect("first open");
        opened.log.close().await.expect("close");
        epoch_file::store(
            &dir,
            &EpochFile {
                incarnation: 1,
                bases: vec![EpochBase {
                    base_last: Some(last),
                    first_index: 8,
                    first_offset: None,
                    lost_end: None,
                }],
            },
        )
        .expect("epoch");

        let mut staging = Staging::<crate::raft_log::FrameStore>::begin(
            &dir,
            0,
            at_index(0),
            &crate::raft_log::FrameStoreConfig::from(&config()),
        )
        .await
        .expect("begin");
        staging
            .append::<Types, Codec>(&Codec, &entries, at_index(0), 5)
            .await
            .expect("append");
        match case {
            "finished" => staging.finish(last).await.expect("finish"),
            "cut" => {
                staging.finish(last).await.expect("finish");
                let steps = std::cell::Cell::new(0);
                let crash = || {
                    steps.set(steps.get() + 1);
                    if steps.get() == 3 {
                        return Err(io::Error::other("crash"));
                    }
                    Ok(())
                };
                adopt_staged(&dir, (4, 1), &crash).expect_err("cut");
                assert!(dir.join(ADOPTING).exists());
            }
            _ => drop(staging),
        }

        let opened = root
            .open()
            .open_copy("orders/0", &dir, "t/ns/orders/0", config())
            .await
            .expect("open");
        assert_eq!(
            crate::log::AppendOnlyLog::tail_offset(&opened.log)
                .await
                .expect("tail"),
            held,
            "{case}"
        );
        opened.log.close().await.expect("close");
        assert!(!dir.join(ADOPTING).exists(), "{case}");
        assert!(!dir.join(STAGING_DIR).exists(), "{case}");
        // The emptied directory's commit is the frame store's alone.
        assert!(
            !dir.join("replica").exists(),
            "{case}: record state written"
        );
        // Hidden from openraft until the gap snapshot installs.
        assert_eq!(
            crate::raft_log::adopted::held(&dir).expect("mark"),
            held > 0,
            "{case}"
        );
    }
}

/// **A staged base is never adopted over a copy that caught up another
/// way.** The member took entries (or a snapshot) while its pull ran, then
/// the pull finished and the member reopened, or crashed between the two:
/// the open discards the staging log and leaves the log as it was.
#[tokio::test]
async fn an_open_discards_a_staged_base_over_a_copy_that_holds_records() {
    use crate::raft_copy::epoch_file::EpochLogId;
    use crate::raft_copy::staging::{STAGING_DIR, Staging};

    let last = EpochLogId {
        index: 4,
        epoch: 0,
        term: 1,
    };
    let root = Root::new();
    let dir = root.shard_dir();
    std::fs::create_dir_all(&dir).expect("dir");
    let opened = root
        .open()
        .open_copy("orders/0", &dir, "t/ns/orders/0", config())
        .await
        .expect("first open");
    opened.log.close().await.expect("close");
    log_in_terms(&dir, &[2, 2, 2]).await;
    epoch_file::store(
        &dir,
        &EpochFile {
            incarnation: 1,
            bases: vec![EpochBase {
                base_last: Some(last),
                first_index: 8,
                first_offset: None,
                lost_end: None,
            }],
        },
    )
    .expect("epoch");
    let entries: Vec<_> = (0..=4).map(|index| normal(1, index, "base")).collect();
    let mut staging = Staging::<crate::raft_log::FrameStore>::begin(
        &dir,
        0,
        at_index(0),
        &crate::raft_log::FrameStoreConfig::from(&config()),
    )
    .await
    .expect("begin");
    staging
        .append::<Types, Codec>(&Codec, &entries, at_index(0), 5)
        .await
        .expect("append");
    staging.finish(last).await.expect("finish");

    assert!(!adopt_staged(&dir, (4, 1), &|| Ok(())).expect("adopt"));
    assert!(!dir.join(STAGING_DIR).exists());
    let opened = root
        .open()
        .open_copy("orders/0", &dir, "t/ns/orders/0", config())
        .await
        .expect("open");
    assert_eq!(
        crate::log::AppendOnlyLog::tail_offset(&opened.log)
            .await
            .expect("tail"),
        3
    );
    opened.log.close().await.expect("close");
    let log = super::frame_open(&dir, "t/ns/orders/0").expect("open");
    let raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    let mut reader = raft.reader();
    let held = openraft::storage::RaftLogReader::try_get_log_entries(&mut reader, 0..3)
        .await
        .expect("read");
    let terms: Vec<u64> = held
        .iter()
        .map(|entry| entry.log_id.leader_id.term)
        .collect();
    assert_eq!(terms, [2, 2, 2], "the copy's own records were replaced");
    raft.frame_store().close().await.expect("close");
}

/// A closed frame log of `entries`, with a commit id on the last.
async fn frame_log_of(dir: &Path, entries: &[crate::raft_log::tests::TestEntry]) {
    use crate::raft_log::frame_log::FrameLogConfig;
    use crate::raft_log::{FrameStore, FrameStoreConfig};
    let config = FrameStoreConfig {
        frames: FrameLogConfig {
            segment_bytes: 200,
            index_spacing_bytes: 48,
            preallocate: false,
            repair_checksum_tail: false,
            verify_all: false,
            keys: None,
        },
        fsync_mode: crate::log::FsyncMode::OnCommit,
        max_records_per_read: 10_000,
        sealed_cache: crate::log::SealedFileCache::new(256),
    };
    let store = FrameStore::open(dir, "t/ns/raft/0", config).expect("open");
    let mut raft = RaftLog::on_frames(store, Codec, crate::raft_log::TailBudget::process())
        .expect("a Raft log");
    append_flushed(&mut raft, entries).await;
    let last = entries.last().expect("an entry").log_id;
    raft.save_committed(Some(last)).await.expect("commit id");
    raft.frame_store().close().await.expect("close");
}

/// Entries `0..len` of a frame log in `dir`, read back through a fresh open.
async fn frame_entries(dir: &Path) -> Vec<u64> {
    let log = super::frame_open(dir, "t/ns/raft/0").expect("open");
    let tail = crate::log::AppendOnlyLog::tail_offset(&log)
        .await
        .expect("tail");
    let records = crate::log::AppendOnlyLog::read_range_with_trims(
        &log,
        ReadRange {
            start: 0,
            max_bytes: usize::MAX,
        },
    )
    .await
    .expect("read");
    log.close().await.expect("close");
    assert_eq!(records.len() as u64, tail, "one record per entry");
    records.iter().map(|record| record.offset).collect()
}

/// A kept frame log's segments are copied in, and the copy opens with the
/// kept entries.
#[tokio::test]
async fn copy_kept_copies_a_frame_log_that_then_opens() {
    let frames: Vec<_> = (0..10).map(|index| normal(1, index, "frames")).collect();
    let kept = tempfile::tempdir().expect("kept");
    frame_log_of(kept.path(), &frames).await;
    let dir = tempfile::tempdir().expect("copy");
    log_of(dir.path(), 4).await;

    crate::raft_copy::start::copy_kept(kept.path(), dir.path(), None, &|| Ok(())).expect("copy");

    assert_eq!(frame_entries(dir.path()).await, (0..10).collect::<Vec<_>>());
    assert!(
        no_temporaries(dir.path()),
        "every temporary was renamed into place"
    );
    assert_eq!(
        crate::raft_copy::commit_id::load(dir.path())
            .expect("commit")
            .0,
        Index::new(0),
        "the saved commit belongs to the log that was replaced"
    );
}

/// A copy rebuilt into an emptied directory saves its commit only as the
/// frame store's: no record log's replica state is left beside the frames.
#[tokio::test]
async fn copy_kept_into_an_emptied_directory_writes_no_record_state() {
    let frames: Vec<_> = (0..4).map(|index| normal(1, index, "frames")).collect();
    let kept = tempfile::tempdir().expect("kept");
    frame_log_of(kept.path(), &frames).await;
    let dir = tempfile::tempdir().expect("copy");

    crate::raft_copy::start::copy_kept(kept.path(), dir.path(), None, &|| Ok(())).expect("copy");

    assert_eq!(frame_entries(dir.path()).await, (0..4).collect::<Vec<_>>());
    assert!(
        !dir.path().join("replica").exists(),
        "an emptied directory got a record log's replica state"
    );
}

/// A voter started from a kept frame log is cut to the base.
#[tokio::test]
async fn a_start_cuts_a_frame_log_to_the_base() {
    let frames: Vec<_> = (0..10).map(|index| normal(1, index, "frames")).collect();
    let kept = tempfile::tempdir().expect("kept");
    frame_log_of(kept.path(), &frames).await;
    let dir = tempfile::tempdir().expect("copy");
    let mut voter = start(Role::Voter);
    voter.accept_loss = AcceptLoss::assumed(true);
    voter.kept = Some(kept.path().to_path_buf());

    start_copy(dir.path(), &voter, &config())
        .await
        .expect("start");

    // The base ends at index 4, so the log ends with it.
    assert_eq!(frame_entries(dir.path()).await, (0..5).collect::<Vec<_>>());
    // The kept directory is only read.
    assert_eq!(
        frame_entries(kept.path()).await,
        (0..10).collect::<Vec<_>>()
    );
}

/// Another open of a frame copy's directory is refused while one is open,
/// and a close hands the directory back.
#[tokio::test]
async fn a_frame_log_holds_its_directory_while_open() {
    let dir = tempfile::tempdir().expect("dir");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let busy = super::frame_open(dir.path(), "t/ns/raft/0").expect_err("a second open");
    assert!(busy.to_string().contains("locked"), "{busy}");
    log.close().await.expect("close");
    super::frame_open(dir.path(), "t/ns/raft/0")
        .expect("open after the close")
        .close()
        .await
        .expect("close");
}

/// Reads a snapshot's end from the first 8 bytes of its data.
fn data_end(data: &[u8]) -> Option<crate::raft_log::CarriedEnd> {
    Some(crate::raft_log::CarriedEnd {
        end: u64::from_be_bytes(data.get(..8)?.try_into().ok()?),
        switched: data.get(8) == Some(&1),
    })
}

/// Folds a snapshot that carries the gap's end offset in its data, as a
/// stream group's fold does.
struct CarriesEnd;

impl crate::raft_copy::GapFold for CarriesEnd {
    fn fold<'a>(
        &'a self,
        _dir: &'a Path,
        log: &'a crate::raft_log::FrameStore,
        base: Option<LogPoint>,
        gap_end: LogPoint,
        first_offset: Option<u64>,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = std::io::Result<crate::raft_log::StoredSnapshot>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let end = log
                .epoch_first_offset(
                    base.map(|base| base.index),
                    gap_end.index.next(),
                    first_offset,
                )
                .map_err(std::io::Error::other)?
                .expect("the base is held");
            Ok(crate::raft_log::StoredSnapshot {
                last: Some(crate::raft_log::SnapshotId {
                    term: gap_end.term,
                    index: gap_end.index,
                }),
                meta: Bytes::new(),
                data: Bytes::copy_from_slice(&end.to_be_bytes()),
            })
        })
    }
}

/// A voter started with a base whose entry 4 holds two records, so the
/// base ends at index 5 but offset 6 and the gap to index 8 ends at offset
/// 9. Closed.
async fn started_over_a_batch(dir: &Path) {
    use crate::log::{AppendRecord, RecordMark};
    let record = || AppendRecord {
        payload: Bytes::from_static(b"r"),
        timestamp_micros: 1,
        mark: RecordMark::None,
        publisher: None,
        headers: None,
    };
    let generation = crate::raft_log::generation_of(1).expect("generation");
    let log = super::frame_open(dir, "t/ns/raft/0").expect("open");
    log.append_for_tests(Index::new(0), vec![record(); 4], generation)
        .await
        .expect("entries 0 to 3");
    log.append_batch_for_tests(Index::new(4), vec![record(), record()], generation)
        .await
        .expect("batch");
    log.close().await.expect("close");
    let lock = crate::disk_log::dir_lock::DirLock::take(dir).expect("lock");
    crate::raft_copy::start::start_with(
        dir,
        &start(Role::Voter),
        &config(),
        Some(&CarriesEnd),
        None,
        lock,
    )
    .await
    .expect("start");
}

fn raft_on(dir: &Path) -> RaftLog<Types, Codec, crate::raft_log::FrameStore> {
    let log = super::frame_open(dir, "t/ns/raft/0").expect("open");
    RaftLog::on_frames(log, Codec, crate::raft_log::TailBudget::process()).expect("a Raft log")
}

/// **A re-formed voter and a learner that installs its gap snapshot put
/// the epoch's first entry at one offset.** The base ends at offset 6, so
/// entry 8 starts at offset 9, not at its index. The voter starts there
/// from its purged id, the learner from the snapshot's end; a purged id
/// that said 8 would decide the voter's conditionals at another offset than
/// the learner's.
#[tokio::test]
async fn a_re_formed_voter_and_a_learner_start_the_epoch_at_one_offset() {
    let voter = tempfile::tempdir().expect("voter");
    started_over_a_batch(voter.path()).await;
    let snapshot = crate::raft_log::snapshot::read(voter.path(), None)
        .expect("read")
        .expect("a snapshot");
    assert_eq!(data_end(&snapshot.data).map(|carried| carried.end), Some(9));
    let mut raft = raft_on(voter.path());
    append_flushed(&mut raft, &[normal(2, 8, "next")]).await;
    let on_voter = (
        raft.frame_store().index_at_offset(9).expect("at 9"),
        raft.frame_store()
            .next_offset_after(Index::new(8))
            .expect("end"),
    );
    raft.frame_store().close().await.expect("close");

    let learner = tempfile::tempdir().expect("learner");
    let mut raft = raft_on(learner.path());
    let snapshots = crate::raft_log::SnapshotStore::open_reading_ends(learner.path(), data_end)
        .expect("snapshots");
    raft.purge_within(&snapshots).expect("nothing purged");
    assert!(snapshots.install(snapshot).await.expect("install"));
    raft.purge(log_id(1, 7)).await.expect("purge");
    append_flushed(&mut raft, &[normal(2, 8, "next")]).await;
    let on_learner = (
        raft.frame_store().index_at_offset(9).expect("at 9"),
        raft.frame_store()
            .next_offset_after(Index::new(8))
            .expect("end"),
    );
    raft.frame_store().close().await.expect("close");
    assert_eq!(on_voter, (Index::new(8), Some(10)));
    assert_eq!(on_learner, on_voter);
}

/// **A re-formed voter whose base holds the offset-rule marker starts the
/// epoch under the rule.** The purged id it writes at the gap's end says so,
/// so an entry after the gap that holds no record takes no offset, as it
/// does on every member that read the marker from the log.
#[tokio::test]
async fn a_re_formed_voter_over_the_marker_starts_the_epoch_switched() {
    use crate::log::{AppendRecord, RecordMark};
    let dir = tempfile::tempdir().expect("dir");
    let record = |mark| AppendRecord {
        payload: Bytes::from_static(b"r"),
        timestamp_micros: 1,
        mark,
        publisher: None,
        headers: None,
    };
    let generation = crate::raft_log::generation_of(1).expect("generation");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    log.append_for_tests(
        Index::new(0),
        vec![
            record(RecordMark::None),
            record(RecordMark::None),
            record(RecordMark::OffsetRule),
            record(RecordMark::None),
            record(RecordMark::None),
        ],
        generation,
    )
    .await
    .expect("entries 0 to 4");
    log.close().await.expect("close");
    let lock = crate::disk_log::dir_lock::DirLock::take(dir.path()).expect("lock");
    crate::raft_copy::start::start_with(
        dir.path(),
        &start(Role::Voter),
        &config(),
        Some(&CarriesEnd),
        None,
        lock,
    )
    .await
    .expect("start");
    let mut raft = raft_on(dir.path());
    append_flushed(&mut raft, &[blank(2, 8), normal(2, 9, "next")]).await;
    let store = raft.frame_store();
    // The base ends at offset 5; the gap still reserves one offset per
    // index it skips, so entry 8 starts at 8 and, holding no record, takes
    // none.
    assert_eq!(
        store.next_offset_after(Index::new(8)).expect("end"),
        Some(8)
    );
    assert_eq!(
        store.next_offset_after(Index::new(9)).expect("end"),
        Some(9)
    );
    store.close().await.expect("close");
}

/// **A re-formed voter's first append refuses a purged id that ends the
/// gap anywhere but where the base does, before it opens the gap.** Its
/// conditionals are decided at the purged id's end, so opening the gap at
/// the base's end would put them at one offset and the entries at another.
#[tokio::test]
async fn a_purged_id_that_disagrees_with_the_bases_end_is_refused() {
    let dir = tempfile::tempdir().expect("dir");
    started_over_a_batch(dir.path()).await;
    let generation = crate::raft_log::generation_of(1).expect("generation");
    crate::raft_log::store_purged(dir.path(), Index::new(7), generation, 8, false).expect("purged");
    let mut raft = raft_on(dir.path());
    let refused = crate::raft_log::tests::writes::append(&mut raft, &[normal(2, 8, "next")])
        .await
        .map(drop)
        .expect_err("the gap ends at 9, the purged id at 8");
    assert!(
        refused.to_string().contains("ends the re-form's gap"),
        "{refused}"
    );
    // Refused before the gap opens: the log still ends at the base.
    assert_eq!(raft.frame_store().tail_offset_now(), 6);
    raft.frame_store().close().await.expect("close");
}

/// Where an entry starts while every entry takes one offset.
fn at_index(index: u64) -> crate::raft_log::CarriedEnd {
    crate::raft_log::CarriedEnd {
        end: index,
        switched: false,
    }
}
