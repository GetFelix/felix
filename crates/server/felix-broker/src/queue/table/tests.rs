//! Each test pins one rule of `docs/formal/FelixRaftGroups.tla`'s `Step`,
//! named after the knob that removes it there, and fails with the rule
//! taken out of [`GroupTable::apply`].

use super::*;
use crate::queue::entry::Claims;

const TERM: u64 = 2;

fn hydrated(index: u64) -> CreationToken {
    CreationToken {
        term: TERM,
        index,
        by: CreatedBy::Hydrate,
    }
}

fn seeked(term: u64, index: u64) -> CreationToken {
    CreationToken {
        term,
        index,
        by: CreatedBy::Seek,
    }
}

fn entry(group: &str, op: GroupOp) -> GroupEntry {
    GroupEntry {
        group: group.to_owned(),
        op,
    }
}

/// Applies entries at consecutive indexes from 1, in `TERM`.
struct Log {
    table: ShardGroups,
    next: u64,
}

impl Log {
    fn new() -> Self {
        Self {
            table: ShardGroups::default(),
            next: 1,
        }
    }

    fn at(&self) -> u64 {
        self.next
    }

    fn apply(&mut self, group: &str, op: GroupOp) -> Folded {
        let index = self.next;
        self.next += 1;
        self.table.apply(TERM, index, &entry(group, op))
    }

    fn state(&self, group: &str) -> Option<&GroupState> {
        self.table.table().group(group)
    }
}

/// A group's first advance creates it at its token; later advances only
/// move the cursor forward.
#[test]
fn an_advance_creates_the_group_and_only_moves_forward() {
    let mut log = Log::new();
    let cre = hydrated(0);
    log.apply("a", GroupOp::Advance { cre, to: 5 });
    log.apply("a", GroupOp::Advance { cre, to: 3 });
    let state = log.state("a").expect("created");
    assert_eq!((state.cre, state.cursor), (cre, 5));
    log.apply("a", GroupOp::Advance { cre, to: 9 });
    assert_eq!(log.state("a").expect("live").cursor, 9);
}

/// CreationCheck: an advance decided before a seek lands after it and is
/// dropped, so it never undoes the seek.
#[test]
fn creation_check_a_late_advance_does_not_undo_a_seek() {
    let mut log = Log::new();
    let old = hydrated(0);
    log.apply("a", GroupOp::Advance { cre: old, to: 4 });
    let seek_at = log.at();
    log.apply(
        "a",
        GroupOp::Seek {
            to: 1,
            if_new: false,
        },
    );
    let folded = log.apply("a", GroupOp::Advance { cre: old, to: 8 });
    assert_eq!(
        folded,
        Folded::Dropped {
            tracker_dropped: false
        }
    );
    let state = log.state("a").expect("live");
    assert_eq!((state.cre, state.cursor), (seeked(TERM, seek_at), 1));
    // The seek's own incarnation moves it.
    log.apply(
        "a",
        GroupOp::Advance {
            cre: seeked(TERM, seek_at),
            to: 3,
        },
    );
    assert_eq!(log.state("a").expect("live").cursor, 3);
}

/// A seek's token is its log id: a seek dropped at a change of leader and a
/// later seek at the same index in another term are different incarnations.
#[test]
fn creation_check_the_seeks_term_is_part_of_its_token() {
    let mut table = GroupTable::default();
    let seek = entry(
        "a",
        GroupOp::Seek {
            to: 2,
            if_new: false,
        },
    );
    table.apply(3, 1, &seek);
    let other_term = entry(
        "a",
        GroupOp::Advance {
            cre: seeked(2, 1),
            to: 7,
        },
    );
    assert!(matches!(
        table.apply(3, 2, &other_term),
        Folded::Dropped { .. }
    ));
    assert_eq!(table.group("a").expect("live").cursor, 2);
}

/// DeleteWatermark: a write decided before a delete of its group does not
/// bring the group back.
#[test]
fn delete_watermark_a_late_write_does_not_revive_a_deleted_group() {
    let mut log = Log::new();
    let cre = hydrated(0);
    log.apply("a", GroupOp::Advance { cre, to: 4 });
    log.apply("a", GroupOp::Delete);
    for op in [
        GroupOp::Advance { cre, to: 8 },
        GroupOp::DeadLetter { cre, offset: 5 },
    ] {
        assert!(matches!(log.apply("a", op), Folded::Dropped { .. }));
    }
    assert_eq!(log.state("a"), None);
    // A tracker hydrated after the delete creates it again.
    let after = hydrated(log.at() - 1);
    log.apply("a", GroupOp::Advance { cre: after, to: 2 });
    assert_eq!(log.state("a").expect("again").cursor, 2);
}

/// StaleByHyd, the rejected rule: a delete of another group leaves a live
/// group's writes alone, however early its tracker hydrated.
#[test]
fn stale_by_hyd_a_delete_of_another_group_leaves_a_live_group_alone() {
    let mut log = Log::new();
    let cre = hydrated(0);
    log.apply("a", GroupOp::Advance { cre, to: 2 });
    log.apply("b", GroupOp::Advance { cre, to: 1 });
    log.apply("b", GroupOp::Delete);
    assert_eq!(
        log.apply("a", GroupOp::Advance { cre, to: 6 }),
        Folded::Applied
    );
    assert_eq!(
        log.apply("a", GroupOp::DeadLetter { cre, offset: 6 }),
        Folded::Applied
    );
    let state = log.state("a").expect("live");
    assert_eq!((state.cursor, state.dead.len()), (6, 1));
    assert!(log.state("b").is_none());
}

/// RefreshOnDrop: a dropped write carrying this member's tracker's token
/// forgets the tracker; one carrying another token leaves it.
#[test]
fn refresh_on_drop_a_dropped_write_of_the_tracker_forgets_it() {
    let mut log = Log::new();
    // Hydrated before another group's delete, with nothing committed yet.
    let early = hydrated(0);
    log.table.track("a", early, 1);
    log.apply("b", GroupOp::Advance { cre: early, to: 1 });
    log.apply("b", GroupOp::Delete);
    let stranger = hydrated(0);
    log.table.track("c", stranger, 1);
    assert_eq!(
        log.apply(
            "a",
            GroupOp::DeadLetter {
                cre: early,
                offset: 3
            }
        ),
        Folded::Dropped {
            tracker_dropped: true
        }
    );
    assert_eq!(log.table.tracker("a"), None);
    assert_eq!(log.table.tracker("c"), Some(stranger));
    // Applied writes leave the tracker in place.
    let fresh = hydrated(log.at() - 1);
    log.table.track("a", fresh, 1);
    assert_eq!(
        log.apply("a", GroupOp::Advance { cre: fresh, to: 1 }),
        Folded::Applied
    );
    assert_eq!(log.table.tracker("a"), Some(fresh));
}

/// Trackers are bound to a term: ending a term forgets that term's and
/// earlier ones, and keeps a later term's, from leading again since.
#[test]
fn term_bound_trackers_end_with_their_term() {
    let mut groups = ShardGroups::default();
    groups.track("a", hydrated(0), 3);
    groups.track("b", hydrated(0), 4);
    groups.end_term(3);
    assert_eq!(groups.tracker("a"), None);
    assert_eq!(groups.tracker("b"), Some(hydrated(0)));
}

/// A deposed member can still name trackers when it installs a snapshot,
/// if its deposition has not been handled yet. The install replaces the
/// table and forgets them.
#[test]
fn a_reset_forgets_a_deposed_terms_trackers() {
    let mut groups = ShardGroups::default();
    groups.track("a", hydrated(0), 3);
    groups.reset(GroupTable::default());
    assert_eq!(groups.tracker("a"), None);
}

/// KeepRedriven: a redrive keeps the record owed in the table until it is
/// settled, a seek keeps it, and dead-lettering it again moves it back.
#[test]
fn keep_redriven_a_redriven_record_stays_owed_until_finished() {
    let mut log = Log::new();
    let cre = hydrated(0);
    log.apply("a", GroupOp::Advance { cre, to: 2 });
    log.apply("a", GroupOp::DeadLetter { cre, offset: 2 });
    log.apply("a", GroupOp::Advance { cre, to: 3 });
    log.apply("a", GroupOp::Redrive { cre, offset: 2 });
    let state = log.state("a").expect("live");
    assert_eq!(
        (&state.dead, &state.redriven),
        (&BTreeSet::new(), &BTreeSet::from([2]))
    );
    log.apply(
        "a",
        GroupOp::Seek {
            to: 0,
            if_new: false,
        },
    );
    let cre = log.state("a").expect("live").cre;
    assert_eq!(log.state("a").expect("live").redriven, BTreeSet::from([2]));
    log.apply("a", GroupOp::DeadLetter { cre, offset: 2 });
    let state = log.state("a").expect("live");
    assert_eq!(
        (&state.dead, &state.redriven),
        (&BTreeSet::from([2]), &BTreeSet::new())
    );
    log.apply("a", GroupOp::Redrive { cre, offset: 2 });
    log.apply("a", GroupOp::FinishRedrive { cre, offset: 2 });
    let state = log.state("a").expect("live");
    assert!(state.dead.is_empty() && state.redriven.is_empty());
}

/// A redrive or discard of a record that is not a dead letter changes
/// nothing, and neither, nor a finish, creates a group.
#[test]
fn user_writes_never_create_a_group_or_invent_a_dead_letter() {
    let mut log = Log::new();
    let cre = hydrated(0);
    for op in [
        GroupOp::Redrive { cre, offset: 1 },
        GroupOp::FinishRedrive { cre, offset: 1 },
        GroupOp::Discard { cre, offset: 1 },
    ] {
        log.apply("a", op);
    }
    assert!(log.state("a").is_none());
    log.apply("a", GroupOp::Advance { cre, to: 1 });
    log.apply("a", GroupOp::Redrive { cre, offset: 5 });
    log.apply("a", GroupOp::DeadLetter { cre, offset: 4 });
    log.apply("a", GroupOp::Discard { cre, offset: 4 });
    let state = log.state("a").expect("live");
    assert!(state.dead.is_empty() && state.redriven.is_empty());
}

/// A dead letter is never the write that creates a group (the creating
/// advance comes first), but if one is, the cursor starts at 0 rather than
/// pass records nobody settled.
#[test]
fn a_dead_letter_on_an_absent_group_skips_nothing() {
    let mut log = Log::new();
    log.apply(
        "a",
        GroupOp::DeadLetter {
            cre: hydrated(0),
            offset: 7,
        },
    );
    let state = log.state("a").expect("created");
    assert_eq!((state.cursor, state.dead.len()), (0, 1));
}

/// A rebuild may overlap entries applied after it: an index at or below
/// the last applied is a replay and changes nothing.
#[test]
fn a_replayed_index_is_ignored() {
    let mut table = GroupTable::default();
    let cre = hydrated(0);
    let advance = |to| entry("a", GroupOp::Advance { cre, to });
    table.apply(TERM, 4, &advance(3));
    assert_eq!(table.apply(TERM, 4, &advance(9)), Folded::Replayed);
    assert_eq!(
        table.apply(TERM, 2, &entry("a", GroupOp::Delete)),
        Folded::Replayed
    );
    assert_eq!(table.group("a").expect("live").cursor, 3);
    assert_eq!(table.applied(), 4);
}

/// Two members that fold the same entries hold equal tables, whatever
/// trackers each keeps.
#[test]
fn the_same_entries_fold_to_the_same_table() {
    let cre = hydrated(0);
    let entries = [
        entry("a", GroupOp::Advance { cre, to: 3 }),
        entry("b", GroupOp::Advance { cre, to: 1 }),
        entry("a", GroupOp::DeadLetter { cre, offset: 3 }),
        entry("b", GroupOp::Delete),
        entry("a", GroupOp::Redrive { cre, offset: 3 }),
        entry(
            "c",
            GroupOp::Seek {
                to: 4,
                if_new: true,
            },
        ),
    ];
    let mut leader = ShardGroups::default();
    leader.track("a", cre, 1);
    let mut follower = ShardGroups::default();
    for (index, entry) in (1..).zip(&entries) {
        leader.apply(TERM, index, entry);
        follower.apply(TERM, index, entry);
    }
    assert_eq!(leader.table(), follower.table());
    assert_eq!(leader.table().last_delete(), 4);
}

fn claim(cre: CreationToken, holder: Option<&str>, records: &[(u64, u32)]) -> GroupOp {
    GroupOp::Claim {
        cre,
        claims: Claims {
            holder: holder.map(|name| ClaimHolder {
                principal: "svc".to_owned(),
                name: name.to_owned(),
            }),
            visibility_ms: 30_000,
            records: records.to_vec(),
        },
    }
}

/// **Claims are part of the folded state**, so a member that becomes leader
/// holds every claim the old leader wrote: a later claim on a record
/// replaces the earlier, and the cursor passing a record, a dead letter or a
/// seek ends its claim.
#[test]
fn claims_fold_until_the_record_is_passed() {
    let cre = hydrated(0);
    let mut log = Log::new();
    log.apply("g", GroupOp::Advance { cre, to: 0 });
    log.apply(
        "g",
        claim(cre, Some("a"), &[(0, 1), (1, 1), (2, 1), (3, 1)]),
    );
    log.apply("g", claim(cre, Some("b"), &[(1, 2)]));
    log.apply("g", GroupOp::Advance { cre, to: 1 });
    log.apply("g", GroupOp::DeadLetter { cre, offset: 2 });
    let state = log.table.table().group("g").expect("group").clone();
    let held: Vec<(u64, u32, &str)> = state
        .claims
        .iter()
        .map(|(o, c)| {
            (
                *o,
                c.attempts,
                c.holder.as_ref().expect("named").name.as_str(),
            )
        })
        .collect();
    assert_eq!(held, [(1, 2, "b"), (3, 1, "a")]);

    // A claim below the cursor is a late one for a finished record.
    log.apply("g", claim(cre, None, &[(0, 2)]));
    assert!(
        !log.table
            .table()
            .group("g")
            .expect("group")
            .claims
            .contains_key(&0)
    );

    log.apply(
        "g",
        GroupOp::Seek {
            to: 0,
            if_new: false,
        },
    );
    assert!(
        log.table
            .table()
            .group("g")
            .expect("group")
            .claims
            .is_empty()
    );
}

/// A claim decided for a gone incarnation is dropped like any other write,
/// and a claim never creates a group.
#[test]
fn a_stale_or_orphan_claim_changes_nothing() {
    let cre = hydrated(0);
    let mut log = Log::new();
    log.apply("g", claim(cre, None, &[(0, 1)]));
    assert!(log.table.table().group("g").is_none());
    log.apply("g", GroupOp::Advance { cre, to: 0 });
    log.apply(
        "g",
        GroupOp::Seek {
            to: 0,
            if_new: false,
        },
    );
    log.apply("g", claim(cre, None, &[(0, 1)]));
    assert!(
        log.table
            .table()
            .group("g")
            .expect("group")
            .claims
            .is_empty()
    );
}

/// Versions 1 to 3 held no acks above the cursor, no attempt counts or no
/// settings, and no release wrote them: they are refused, never loaded as a
/// table without them.
#[test]
fn tables_before_version_4_are_refused() {
    let mut bytes = busy_table().encode().to_vec();
    for version in [1, 2, 3] {
        bytes[0] = version;
        let refused = GroupTable::decode(&bytes).expect_err("an old table loaded");
        assert_eq!(refused, TableRefused::Version(version));
        assert!(refused.to_string().contains(&format!("version {version}")));
    }
}

/// A table folded from every kind of write.
fn busy_table() -> GroupTable {
    let cre = hydrated(0);
    let mut log = Log::new();
    log.apply("a", GroupOp::Advance { cre, to: 3 });
    log.apply("a", GroupOp::DeadLetter { cre, offset: 3 });
    log.apply("a", GroupOp::DeadLetter { cre, offset: 5 });
    log.apply("a", GroupOp::DeadLetter { cre, offset: 6 });
    log.apply("a", GroupOp::Redrive { cre, offset: 3 });
    log.apply("a", GroupOp::Advance { cre, to: 7 });
    log.apply("a", claim(cre, Some("w"), &[(8, 1), (9, 2)]));
    log.apply("a", GroupOp::Ack { cre, offset: 11 });
    log.apply(
        "a",
        GroupOp::Attempts {
            cre,
            records: vec![(3, 2), (10, 3)],
        },
    );
    log.apply("b", GroupOp::Advance { cre, to: 1 });
    log.apply("b", GroupOp::Delete);
    log.apply(
        "ünïcode",
        GroupOp::Seek {
            to: 2,
            if_new: false,
        },
    );
    log.apply(
        "a",
        GroupOp::Configure {
            claims: ClaimsSetting::Durable,
        },
    );
    log.apply(
        "b",
        GroupOp::Configure {
            claims: ClaimsSetting::Leader,
        },
    );
    log.table.table().clone()
}

/// A snapshot's table loads back equal, so a member that installs it holds
/// the table its sender folded.
#[test]
fn a_table_round_trips() {
    let table = busy_table();
    assert_eq!(GroupTable::decode(&table.encode()), Ok(table.clone()));
    let empty = GroupTable::default();
    assert_eq!(GroupTable::decode(&empty.encode()), Ok(empty));
    assert_eq!(table.last_delete(), 11);
    assert_eq!(table.applied(), 14);
    assert_eq!(table.group("a").expect("a").claims.len(), 2);
    assert_eq!(table.group("a").expect("a").acked.len(), 1);
    assert_eq!(table.group("a").expect("a").attempts.len(), 2);
    assert_eq!(table.setting("a"), Some(ClaimsSetting::Durable));
    assert_eq!(table.setting("b"), Some(ClaimsSetting::Leader));
}

/// Every prefix, a trailing byte, an unknown version or creation kind, and
/// offsets out of order are refused.
#[test]
fn a_damaged_table_is_refused() {
    let bytes = busy_table().encode();
    for len in 0..bytes.len() {
        assert!(GroupTable::decode(&bytes[..len]).is_err(), "at {len}");
    }
    let mut long = bytes.to_vec();
    long.push(0);
    assert!(GroupTable::decode(&long).is_err());
    let mut version = bytes.to_vec();
    version[0] = 5;
    assert!(GroupTable::decode(&version).is_err());
    // The last setting's code, then the two settings' names swapped.
    let mut setting = bytes.to_vec();
    *setting.last_mut().expect("bytes") = 2;
    assert!(GroupTable::decode(&setting).is_err());
    let settings = bytes.len() - 2 * (4 + 1 + 1);
    let mut unordered = bytes.to_vec();
    unordered[settings + 4] = b'b';
    unordered[settings + 6 + 4] = b'a';
    assert!(GroupTable::decode(&unordered).is_err());
    // Group "a": header 21, name 4 + 1, token 17 (kind last).
    let mut by = bytes.to_vec();
    by[21 + 5 + 16] = 2;
    assert!(GroupTable::decode(&by).is_err());
    // Its dead letters 5 and 6, swapped.
    let dead = 21 + 5 + 17 + 8 + 4;
    let mut unordered = bytes.to_vec();
    unordered[dead + 7] = 6;
    unordered[dead + 15] = 5;
    assert!(GroupTable::decode(&unordered).is_err());
}

/// **An ack above the cursor is part of the folded state** until the cursor
/// passes it, and it ends the record's claim, so a new leader takes the
/// record as settled. A seek voids it; a late one below the cursor and one
/// from a gone incarnation change nothing.
#[test]
fn acks_above_the_cursor_fold_until_the_cursor_passes() {
    let cre = hydrated(0);
    let mut log = Log::new();
    log.apply("g", GroupOp::Advance { cre, to: 0 });
    log.apply("g", claim(cre, Some("a"), &[(0, 1), (1, 1), (2, 1)]));
    log.apply("g", GroupOp::Ack { cre, offset: 2 });
    log.apply("g", GroupOp::Ack { cre, offset: 1 });
    let state = log.state("g").expect("group");
    assert_eq!(state.acked, BTreeSet::from([1, 2]));
    assert_eq!(state.claims.keys().copied().collect::<Vec<_>>(), [0]);
    // A claim never stands on an acked record.
    log.apply("g", claim(cre, None, &[(2, 2)]));
    assert!(!log.state("g").expect("group").claims.contains_key(&2));

    log.apply("g", GroupOp::Advance { cre, to: 2 });
    assert_eq!(log.state("g").expect("group").acked, BTreeSet::from([2]));
    log.apply("g", GroupOp::Ack { cre, offset: 1 });
    assert_eq!(log.state("g").expect("group").acked, BTreeSet::from([2]));

    log.apply(
        "g",
        GroupOp::Seek {
            to: 0,
            if_new: false,
        },
    );
    assert!(log.state("g").expect("group").acked.is_empty());
    // From before the seek: dropped.
    assert_eq!(
        log.apply("g", GroupOp::Ack { cre, offset: 4 }),
        Folded::Dropped {
            tracker_dropped: false
        }
    );
    assert!(log.state("g").expect("group").acked.is_empty());
}

fn attempts(cre: CreationToken, records: &[(u64, u32)]) -> GroupOp {
    GroupOp::Attempts {
        cre,
        records: records.to_vec(),
    }
}

/// Backs `AttemptsKept`: a new leader seeds each record's count from the
/// table, so **attempt counts fold like claims**. A later count replaces an
/// earlier one; the cursor passing a record, an ack, a dead letter or a seek
/// ends it; a redriven record below the cursor keeps it. `Step`'s `attempts`
/// and the pruning in `advance` (`Above`).
#[test]
fn attempts_fold_until_the_record_is_passed() {
    let cre = hydrated(0);
    let mut log = Log::new();
    log.apply("g", GroupOp::Advance { cre, to: 0 });
    log.apply(
        "g",
        attempts(cre, &[(0, 2), (1, 2), (2, 2), (3, 2), (4, 2)]),
    );
    log.apply("g", attempts(cre, &[(1, 3)]));
    log.apply("g", GroupOp::DeadLetter { cre, offset: 0 });
    log.apply("g", GroupOp::Redrive { cre, offset: 0 });
    log.apply("g", attempts(cre, &[(0, 2)]));
    log.apply("g", GroupOp::Advance { cre, to: 2 });
    log.apply("g", GroupOp::Ack { cre, offset: 3 });
    log.apply("g", GroupOp::DeadLetter { cre, offset: 4 });
    let counts = |log: &Log| log.state("g").expect("group").attempts.clone();
    assert_eq!(counts(&log), BTreeMap::from([(0, 2), (2, 2)]));

    // Below the cursor and not redriven, or acked: a late count, ignored.
    log.apply("g", attempts(cre, &[(1, 4), (3, 4)]));
    assert_eq!(counts(&log), BTreeMap::from([(0, 2), (2, 2)]));

    log.apply(
        "g",
        GroupOp::Seek {
            to: 0,
            if_new: false,
        },
    );
    assert!(counts(&log).is_empty());
}

/// Counts decided for a gone incarnation are dropped like any other write,
/// and counts never create a group.
#[test]
fn stale_or_orphan_attempts_change_nothing() {
    let cre = hydrated(0);
    let mut log = Log::new();
    log.apply("g", attempts(cre, &[(0, 2)]));
    assert!(log.state("g").is_none());
    log.apply(
        "g",
        GroupOp::Seek {
            to: 0,
            if_new: false,
        },
    );
    assert_eq!(
        log.apply("g", attempts(cre, &[(0, 2)])),
        Folded::Dropped {
            tracker_dropped: false
        }
    );
    assert!(log.state("g").expect("group").attempts.is_empty());
}

/// Backs `DurableExclusive`: **a group's setting is kept by name**, so a
/// seek or a delete and re-creation leaves a `durable` group `durable`.
/// `Step` keeps `dur` across both. A configure never creates the group and
/// never touches its token, cursor or claims, so the tracker's writes in
/// flight still apply.
#[test]
fn a_setting_survives_seek_and_delete() {
    let cre = hydrated(0);
    let mut log = Log::new();
    let durable = GroupOp::Configure {
        claims: ClaimsSetting::Durable,
    };
    log.apply("g", durable.clone());
    assert!(log.state("g").is_none());
    assert_eq!(log.table.table().setting("g"), Some(ClaimsSetting::Durable));

    log.apply("g", GroupOp::Advance { cre, to: 0 });
    log.apply("g", claim(cre, None, &[(0, 1)]));
    log.apply(
        "g",
        GroupOp::Configure {
            claims: ClaimsSetting::Leader,
        },
    );
    let state = log.state("g").expect("group");
    assert_eq!((state.cre, state.claims.len()), (cre, 1));
    log.apply("g", durable);
    assert_eq!(
        log.apply("g", GroupOp::Advance { cre, to: 1 }),
        Folded::Applied
    );

    log.apply(
        "g",
        GroupOp::Seek {
            to: 0,
            if_new: false,
        },
    );
    assert_eq!(log.table.table().setting("g"), Some(ClaimsSetting::Durable));
    log.apply("g", GroupOp::Delete);
    assert!(log.state("g").is_none());
    assert_eq!(log.table.table().setting("g"), Some(ClaimsSetting::Durable));
    assert_eq!(log.table.table().setting("other"), None);
}

/// Backs `AttemptsKept`: a finish above the cursor keeps the record's count
/// and claim. The ack or advance written with it settles the record; a
/// change of leader can cut those and keep the finish, and the record must
/// then go out with its count. `Step`'s `finish`.
#[test]
fn a_finish_above_the_cursor_keeps_the_count() {
    let cre = hydrated(0);
    let mut log = Log::new();
    log.apply("g", GroupOp::Advance { cre, to: 0 });
    log.apply("g", GroupOp::DeadLetter { cre, offset: 3 });
    log.apply("g", GroupOp::Redrive { cre, offset: 3 });
    log.apply("g", attempts(cre, &[(3, 2)]));
    log.apply("g", claim(cre, None, &[(3, 2)]));
    log.apply("g", GroupOp::FinishRedrive { cre, offset: 3 });
    let state = log.state("g").expect("group");
    assert!(state.redriven.is_empty());
    assert_eq!(state.attempts.get(&3), Some(&2));
    assert!(state.claims.contains_key(&3));

    // Below the cursor the finish settles it, and the count goes.
    log.apply("g", GroupOp::DeadLetter { cre, offset: 3 });
    log.apply("g", GroupOp::Advance { cre, to: 5 });
    log.apply("g", GroupOp::Redrive { cre, offset: 3 });
    log.apply("g", attempts(cre, &[(3, 2)]));
    assert_eq!(log.state("g").expect("group").attempts.get(&3), Some(&2));
    log.apply("g", GroupOp::FinishRedrive { cre, offset: 3 });
    assert!(log.state("g").expect("group").attempts.is_empty());
}
