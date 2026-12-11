use felix_broker::{BrokerError, NotReadable};
use felix_replication::engine::CommitError;
use felix_replication::raft::GroupWriteError;

use felix_replication::engine::Written;

use super::{proposal_error, proposed_of, written_of};

fn stopped() -> CommitError {
    CommitError::LeadershipLost {
        what: "write",
        detail: "the shard's group stopped",
    }
}

/// A group write the proposer took and lost (leader deposed, group
/// stopped) may still commit: retrying could redrive or delete twice.
#[test]
fn a_group_write_lost_after_it_was_queued_is_outcome_unknown() {
    let lost = proposal_error(GroupWriteError {
        error: stopped(),
        may_commit: true,
    });
    assert!(
        matches!(
            lost,
            BrokerError::WriteUnsettled {
                timed_out: false,
                ..
            }
        ),
        "{lost:?}"
    );
}

/// One refused before it was appended, on a lapsed lease or before the
/// proposer took it, is retryable.
#[test]
fn a_group_write_refused_before_its_append_is_retryable() {
    let lapsed = CommitError::LeadershipLost {
        what: "write",
        detail: "no majority has answered this leader lately, so nothing was written",
    };
    for error in [lapsed, stopped()] {
        let refused = proposal_error(GroupWriteError {
            error,
            may_commit: false,
        });
        assert!(
            matches!(refused, BrokerError::StateNotReadable(NotReadable::Refused)),
            "{refused:?}"
        );
    }
}

/// **A group write is waited for at the entry it landed at and woken at
/// the offset after it.** The entry at index 7 ends at offset 3, as on a log
/// whose entries took fewer offsets than indexes. Derived from each other,
/// the wait would check entry 2 and sleep until offset 8.
#[test]
fn a_group_write_keeps_its_entry_and_its_end() {
    let written = Written {
        first: 3,
        end: 3,
        generation: 4,
        index: Some(7),
    };
    let proposed = proposed_of(written).expect("names its entry");
    assert_eq!((proposed.term, proposed.index, proposed.end), (4, 7, 3));
    assert_eq!(written_of(proposed), written);
}

/// **A group write that names no entry is unsettled, not waited for at an
/// entry guessed from its offset.** Past the offset-rule marker the entry
/// below offset 3 need not be entry 2.
#[test]
fn a_group_write_without_its_entry_is_unsettled() {
    let written = Written {
        first: 3,
        end: 3,
        generation: 4,
        index: None,
    };
    let unsettled = proposed_of(written).expect_err("no entry to wait on");
    assert!(
        matches!(
            unsettled,
            BrokerError::WriteUnsettled {
                timed_out: false,
                ..
            }
        ),
        "{unsettled:?}"
    );
}
