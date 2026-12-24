use felix_broker::{BrokerError, ClaimsSetting, NotReadable};
use felix_replication::engine::CommitError;
use felix_replication::raft::GroupWriteError;

use felix_replication::engine::Written;

use super::{memory_write_error, proposal_error, proposed_of, written_of};
use crate::test_support::memory_groups::{LOCAL, engine_served, ticks, ticks_on};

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

/// A memory group's write refused at admission applied nothing and is
/// retryable; one refused at its answer was applied, so it is unsettled.
#[test]
fn a_memory_group_write_is_unsettled_only_once_applied() {
    let refused = memory_write_error(CommitError::NotAppended {
        what: "group write",
        detail: "the memory group has stopped",
    });
    assert!(
        matches!(refused, BrokerError::StateNotReadable(NotReadable::Refused)),
        "{refused:?}"
    );
    let unanswered = memory_write_error(CommitError::LeadershipLost {
        what: "write",
        detail: "this broker's control-plane lease lapsed",
    });
    assert!(
        matches!(
            unanswered,
            BrokerError::WriteUnsettled {
                timed_out: false,
                ..
            }
        ),
        "{unanswered:?}"
    );
}

fn workers() -> felix_broker::GroupKey {
    let mut key = super::any_group_of(&ticks());
    key.group = "workers".to_string();
    key
}

fn deadline() -> std::time::Instant {
    std::time::Instant::now() + std::time::Duration::from_secs(5)
}

/// **An in-memory shard's groups are served from its memory group**: a seek
/// lands in the group's table, at its generation, and a describe reads it
/// back. No Raft member runs the shard.
#[tokio::test]
async fn an_in_memory_shards_groups_live_in_its_memory_group() {
    let served = engine_served().await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    let groups = served.shards.groups();
    let sought = groups
        .seek(
            &workers(),
            0,
            false,
            ClaimsSetting::Leader,
            deadline(),
            || Ok(()),
        )
        .await
        .expect("seek");
    assert_eq!(sought.offset, 0);
    let (generation, table) = served.runtime.memory_groups(&ticks()).expect("served");
    assert_eq!(generation, 5);
    let cre = table
        .read()
        .table()
        .group("workers")
        .expect("in the table")
        .cre;
    assert_eq!(cre.term, 5, "the entry's term is the generation");
    let described = groups
        .describe(&workers(), deadline())
        .await
        .expect("describe");
    assert_eq!(described.committed, Some(0));
}

/// A lapsed lease refuses a read and a write of the groups, with nothing
/// applied.
#[tokio::test]
async fn a_lapsed_lease_refuses_an_in_memory_shards_groups() {
    let served = engine_served().await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    served.lease.surrender();
    let groups = served.shards.groups();
    for refused in [
        groups.describe(&workers(), deadline()).await.map(drop),
        groups
            .seek(
                &workers(),
                0,
                false,
                ClaimsSetting::Leader,
                deadline(),
                || Ok(()),
            )
            .await
            .map(drop),
    ] {
        assert!(
            matches!(
                refused,
                Err(BrokerError::StateNotReadable(NotReadable::Refused))
            ),
            "{refused:?}"
        );
    }
    served.lease.renew();
    let (_, table) = served.runtime.memory_groups(&ticks()).expect("served");
    assert!(table.read().table().group("workers").is_none());
}

/// **A closed memory group's trackers go with it.** The table they were
/// hydrated from is gone, and the next group starts empty.
#[tokio::test]
async fn a_moved_in_memory_shard_drops_its_group_trackers() {
    let served = engine_served().await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    let groups = served.shards.groups();
    groups
        .seek(
            &workers(),
            0,
            false,
            ClaimsSetting::Leader,
            deadline(),
            || Ok(()),
        )
        .await
        .expect("seek");
    // Refused, but it hydrates the group's tracker.
    groups
        .ack(&workers(), 0, deadline())
        .await
        .expect_err("acked a record nobody was handed");
    assert_eq!(groups.tracked(), 1);
    served.feed(&[ticks_on("broker-b", 6)]).await;
    assert_eq!(served.runtime.memory_generation(&ticks()), None);
    assert_eq!(groups.tracked(), 0, "a tracker outlived its memory group");
}
