//! The purge rule of a group that must never restart on a log that begins
//! after its snapshot ([`RaftLog::purge_hides_past`]).
//!
//! A purge removes entries from disk only up to the stored snapshot. Past
//! it, the id is *hidden*: kept in memory, and seen by the log state, reads,
//! truncation and the committed id exactly as a purged id is, while the
//! entries stay on disk. A crash forgets a hidden id and brings its entries
//! back, so what restarts is a log with no entry missing above its snapshot.
//!
//! The next purge or append removes a hidden id's entries for real once a
//! stored snapshot covers it. Until then an append may only continue the
//! entries on disk. One that would start past them is refused: on disk it
//! would leave a hole that nothing covers.
//!
//! Every change here waits first for every append's callback, as a
//! truncation does.

use std::io;
use std::ops::Deref;
use std::sync::Arc;

use super::RaftStore;
use super::purged::{self, Purged};
use super::snapshot::SnapshotStore;
use super::writer::io_error;
use super::{EntryCodec, LogTypes, RaftLog, Shared, generation_of, invalid, term_at, term_of};
use crate::log::position::one_per_entry;
use crate::log::{Index, Offset};
use openraft::type_config::alias::CommittedLeaderIdOf;

/// What a purge past the stored snapshot does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PastSnapshot {
    Refuse,
    Hide,
}

/// The snapshot that bounds a log's purges.
pub(super) struct Covering {
    pub(super) snapshots: SnapshotStore,
    pub(super) past: PastSnapshot,
}

/// The last purged entry as `raft-purged` holds it, and a later one that
/// only this process knows.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Bounds {
    pub(super) on_disk: Option<Purged>,
    /// Always past `on_disk`.
    pub(super) hidden: Option<Purged>,
    /// The end of an adopted base no snapshot has installed over
    /// ([`super::adopted`]): no entry below it is shown. Only while nothing
    /// is purged.
    pub(super) shown_from: Option<Index>,
}

impl Bounds {
    /// The purged id as every reader of the log sees it.
    pub(super) fn purged(&self) -> Option<Purged> {
        self.hidden.or(self.on_disk)
    }
}

impl<C, K, S: RaftStore> RaftLog<C, K, S>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    /// Hide any purge past the snapshot `snapshots` holds, and hold every
    /// append to what that leaves on disk. The rule is in the module docs
    /// of `raft_log::hide` and in `docs/storage-format.md`, "Purging".
    ///
    /// For a group whose state machine is rebuilt from the snapshot: the
    /// metadata store. Fails if the log is already purged past the
    /// snapshot, or a snapshot was already named.
    pub fn purge_hides_past(&self, snapshots: &SnapshotStore) -> io::Result<()> {
        self.bound_purges(snapshots, PastSnapshot::Hide)
    }

    /// Empty the log when the stored snapshot covers its last entry, so it
    /// starts right after the snapshot. A snapshot install ends with this
    /// purge; a crash before it leaves it for the next open.
    ///
    /// Refused when the log's last entry is at the snapshot's index with
    /// another term.
    pub async fn start_after_snapshot(&self, snapshots: &SnapshotStore) -> io::Result<()> {
        let shared = &self.shared;
        shared.drain_flushes().await?;
        let Some(stored) = stored(snapshots)? else {
            return Ok(());
        };
        let on_disk = shared.bounds.lock().on_disk;
        let tail = shared.log.tail_index().await.map_err(io_error)?;
        if tail > stored.index.next() || on_disk.is_some_and(|purged| purged.index >= stored.index)
        {
            return Ok(());
        }
        shared.check_held(stored).await?;
        shared.remove_through(stored, false).await
    }
}

impl<K, S: RaftStore> Shared<K, S> {
    /// The snapshot store a hidden purge is measured against, when this log
    /// hides.
    pub(super) fn hides(&self) -> Option<&SnapshotStore> {
        self.covering
            .get()
            .filter(|covering| covering.past == PastSnapshot::Hide)
            .map(|covering| &covering.snapshots)
    }

    /// Where the entries on disk start: one past the id in `raft-purged`,
    /// whatever is hidden.
    fn first_on_disk(&self) -> Index {
        let base = self.log.base_index();
        match self.bounds.lock().on_disk {
            Some(purged) => base.max(purged.index.next()),
            None => base,
        }
    }

    /// The offset after the entry at `index`, which a purge through it
    /// keeps with the id: read from the log while it holds the entry, else
    /// the stored snapshot's end when the snapshot ends at that entry. Past
    /// both, `index + 1`, which holds only below the offset-rule marker: past
    /// it the purge is refused.
    pub(super) fn end_of(&self, index: Index) -> io::Result<Offset> {
        let log = &self.log;
        if index >= self.first_index() && index < log.tail_index_now() {
            return log.next_offset_after(index).map_err(io_error);
        }
        let covered = self
            .covering
            .get()
            .and_then(|covering| covering.snapshots.covered_end());
        match covered {
            Some((last, end)) if last.index == index => Ok(end),
            _ if self.known_switched_below(index) => Err(invalid(format!(
                "{}: entry {index} is past the offset-rule marker, so one past its index is not its end",
                self.label()
            ))),
            _ => Ok(one_per_entry::offset_after(index)),
        }
    }

    /// Whether the purged id or the stored snapshot says the entries after
    /// it, up to `index`, come after the offset-rule marker.
    fn known_switched_below(&self, index: Index) -> bool {
        let purged = self
            .bounds
            .lock()
            .purged()
            .is_some_and(|purged| purged.switched && purged.index < index);
        purged
            || self
                .covering
                .get()
                .and_then(|covering| covering.snapshots.covered_point())
                .is_some_and(|(last, carried)| carried.switched && last.index < index)
    }

    /// The offset of the entry at `first` that an append starts with. Past
    /// the log's end the append restarts the log, right after the purged id
    /// or the stored snapshot, where that entry ends. With neither below
    /// `first` there is no entry to end, and `first` stands in.
    pub(super) fn append_offset(&self, first: Index) -> io::Result<Offset> {
        if first <= self.log.tail_index_now() {
            return super::writer::first_offset(&self.log, first);
        }
        let below = first
            .prev()
            .expect("an index past the log's tail is above zero");
        if let Some(purged) = self.bounds.lock().purged().filter(|p| p.index == below) {
            return Ok(purged.end());
        }
        let covered = self
            .covering
            .get()
            .and_then(|covering| covering.snapshots.covered_end())
            .filter(|(last, _)| last.index == below);
        match covered {
            Some((_, end)) => Ok(end),
            None if self.known_switched_below(first) => Err(invalid(format!(
                "{}: entry {first} is past the offset-rule marker with no end below it",
                self.label()
            ))),
            None => Ok(one_per_entry::offset_at(first)),
        }
    }

    /// Whether the entry at `first` an append starts with comes after the
    /// offset-rule marker, from the same place [`Self::append_offset`]
    /// takes its offset: the log, else the purged id just below, else the
    /// stored snapshot that ends there. With none of them below `first`
    /// nothing was switched: the marker is an entry, and some member's log
    /// or snapshot below it would say so.
    pub(super) fn append_rule(&self, first: Index) -> io::Result<bool> {
        if first <= self.log.tail_index_now() {
            return self.log.switched_at(first).map_err(io_error);
        }
        let below = first
            .prev()
            .expect("an index past the log's tail is above zero");
        if let Some(purged) = self.bounds.lock().purged().filter(|p| p.index == below) {
            return Ok(purged.switched);
        }
        Ok(self
            .covering
            .get()
            .and_then(|covering| covering.snapshots.covered_point())
            .is_some_and(|(last, carried)| last.index == below && carried.switched))
    }

    /// Fails when the log holds an entry at `id`'s index with another term.
    pub(super) async fn check_held(&self, id: Purged) -> io::Result<()> {
        let log = &self.log;
        let tail = log.tail_index().await.map_err(io_error)?;
        if id.index < self.first_on_disk() || id.index >= tail {
            return Ok(());
        }
        let held = term_at(log.writer_at(id.index).await.map_err(io_error)?, id.index)?;
        let asked = term_of(id.generation, id.index)?;
        if held != asked {
            return Err(invalid(format!(
                "{}: asked to purge through index {} of term {asked}, but the entry there is of term {held}",
                self.label(),
                id.index
            )));
        }
        Ok(())
    }

    /// Purge through `purged` on disk: the id first, then the segments.
    /// With `behind`, the segments are unlinked behind the caller unless the
    /// purge empties the log, which resets it here. The caller of a purge
    /// that may empty the log has waited for every append's callback.
    pub(super) async fn remove_through(&self, purged: Purged, behind: bool) -> io::Result<()> {
        self.store_purged(purged).await?;
        let log = &self.log;
        let first = purged.index.next();
        if first >= log.tail_index().await.map_err(io_error)? {
            log.reset_to(first, purged.end(), purged.switched)
                .await
                .map_err(io_error)
        } else {
            if behind {
                self.removals
                    .behind(log, Arc::clone(&self.setup.label), first);
                return Ok(());
            }
            log.trim_before(first).await.map(drop).map_err(io_error)
        }
    }

    /// Put `purged` on disk and in the bounds, removing nothing. Alone it
    /// leaves every record below the id in place, as a re-formed copy keeps
    /// its base below the gap.
    pub(super) async fn store_purged(&self, purged: Purged) -> io::Result<()> {
        let log = &self.log;
        // A stopped log refuses the reset a purge past the end needs, so it
        // takes no new id either.
        if log.is_poisoned() {
            return Err(io::Error::other(format!(
                "{}: the log is stopped",
                self.label()
            )));
        }
        let dir = self.dir().to_path_buf();
        let adopted = self.bounds.lock().shown_from.is_some();
        // Refused once closed: the directory may already be another log's.
        let writer = log.clone();
        felix_common::blocking::spawn(move || {
            // Outside `write_while_open` so the fence is not acquired twice.
            writer.carry_floor_before_purge()?;
            writer.write_while_open(|| {
                purged::store(&dir, &purged)?;
                // After the id: the base is never shown without it.
                if adopted {
                    super::adopted::remove(&dir)?;
                }
                Ok(())
            })
        })
        .await
        .map_err(io::Error::other)?
        .map_err(io_error)?;
        {
            let mut bounds = self.bounds.lock();
            bounds.on_disk = Some(purged);
            bounds.shown_from = None;
            if bounds
                .hidden
                .is_some_and(|hidden| hidden.index <= purged.index)
            {
                bounds.hidden = None;
            }
        }
        Ok(())
    }

    /// Purge through `asked`: remove what the stored snapshot covers and
    /// hide the rest. An id at or below the purged id asks for nothing new,
    /// and still removes what a snapshot has come to cover since. The caller
    /// has waited for every append's callback.
    pub(super) async fn purge_hiding(
        &self,
        snapshots: &SnapshotStore,
        asked: Purged,
    ) -> io::Result<()> {
        let bounds = *self.bounds.lock();
        let target = match bounds.purged() {
            Some(purged) if asked.index <= purged.index => purged,
            _ => {
                self.check_held(asked).await?;
                asked
            }
        };
        // The snapshot's own id when it stops short of the target.
        let removable = match stored(snapshots)? {
            Some(stored) if stored.index < target.index => Some(stored),
            Some(_) => Some(target),
            None => None,
        };
        if let Some(removable) = removable
            && bounds
                .on_disk
                .is_none_or(|on_disk| on_disk.index < removable.index)
        {
            if removable != target {
                self.check_held(removable).await?;
            }
            self.remove_through(removable, false).await?;
        }
        let mut bounds = self.bounds.lock();
        bounds.hidden = bounds
            .on_disk
            .is_none_or(|on_disk| on_disk.index < target.index)
            .then_some(target);
        Ok(())
    }

    /// Let an append that begins at `first` in, or refuse it with the log
    /// untouched. The rule is [`admission`].
    pub(super) async fn admit(
        self: &Arc<Self>,
        snapshots: &SnapshotStore,
        first: Index,
    ) -> io::Result<()> {
        let log = &self.log;
        let tail = log.tail_index_now();
        if self.bounds.lock().hidden.is_none() && first == tail && tail > self.first_on_disk() {
            return Ok(());
        }

        // What follows may empty the log, which a flush in flight must not
        // find gone. openraft sends one write at a time, so no append is
        // queued behind this one.
        self.drain_flushes().await?;
        let tail = log.tail_index().await.map_err(io_error)?;
        let bounds = *self.bounds.lock();
        let covered = stored(snapshots)?;
        // Decided before anything is removed, so a refusal changes nothing.
        let purge =
            admission(bounds, covered, self.first_on_disk(), tail, first).map_err(|why| {
                invalid(format!(
                    "{}: an append at index {first} {why} (entries on disk end at {tail}, purged \
                 through {:?} on disk and {:?} in memory, snapshot through {:?})",
                    self.label(),
                    bounds.on_disk.map(|purged| purged.index),
                    bounds.hidden.map(|purged| purged.index),
                    covered.map(|stored| stored.index),
                ))
            })?;
        if let Some(purge) = purge {
            self.check_held(purge).await?;
            self.remove_through(purge, false).await?;
        }
        if first > log.tail_index().await.map_err(io_error)? {
            log.reset_to(first, self.append_offset(first)?, self.append_rule(first)?)
                .await
                .map_err(io_error)?;
        }
        Ok(())
    }
}

/// Whether an append that begins at `first` may be written, and the id to
/// purge through on disk before it is. `Err` says why not.
///
/// `first_on_disk..tail` are the entries on disk. Let in:
/// - an append that continues them, unless a hidden id says they are
///   purged and no stored snapshot covers it;
/// - with no entry left above the purged id, one that starts right after
///   it or right after the stored snapshot;
/// - the first append to a log with no entry, no purged id and no stored
///   snapshot, which has nothing to leave a hole after.
///
/// A hidden id the stored snapshot covers counts as purged on disk, and is
/// the id returned.
fn admission(
    bounds: Bounds,
    covered: Option<Purged>,
    first_on_disk: Index,
    tail: Index,
    first: Index,
) -> Result<Option<Purged>, &'static str> {
    const NO_HOLE: &str = "would leave a log that starts after its snapshot: the entries below it \
                           were purged past the stored snapshot";
    const NOT_NEXT: &str = "does not continue the log";
    let hidden = match bounds.hidden {
        Some(hidden) if first <= hidden.index => return Err("is at or below the purged id"),
        Some(hidden) if covered.is_none_or(|stored| stored.index < hidden.index) => {
            // Stays hidden, so the entries on disk must reach this append.
            return if first == tail {
                Ok(None)
            } else {
                Err(NO_HOLE)
            };
        }
        hidden => hidden,
    };
    let purged = hidden.or(bounds.on_disk);
    let first_kept = purged.map_or(first_on_disk, |purged| {
        first_on_disk.max(purged.index.next())
    });
    if tail > first_kept {
        return if first == tail {
            Ok(hidden)
        } else {
            Err(NOT_NEXT)
        };
    }
    match (purged, covered) {
        (Some(purged), _) if purged.index.next() == first => Ok(hidden),
        (purged, Some(stored))
            if stored.index.next() == first
                && purged.is_none_or(|purged| purged.index < stored.index) =>
        {
            Ok(Some(stored))
        }
        (None, None) if first >= tail => Ok(None),
        _ => Err("follows neither the purged id nor the stored snapshot"),
    }
}

/// The last entry the stored snapshot covers, as a purged id that ends
/// where the snapshot does.
fn stored(snapshots: &SnapshotStore) -> io::Result<Option<Purged>> {
    snapshots
        .covered_point()
        .map(|(last, carried)| {
            Ok(Purged::ending_at(
                last.index,
                generation_of(last.term)?,
                carried.end,
                carried.switched,
            ))
        })
        .transpose()
}
