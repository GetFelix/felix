//! Test-only gates that stop a flush, an fsync or a purge's unlinks at a
//! chosen point, and count how often each was reached.

use std::sync::atomic::{AtomicU64, Ordering};

use super::FrameStore;

/// The steps of a flush that finishes a seal, where a test can stop it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SealStep {
    /// The sync of the sealed segment failed; the log is not yet poisoned.
    SealSyncFailed,
    /// The sealed segment was synced.
    SealedSynced,
    /// The active segment was synced; the seal lock is not yet taken.
    BeforeRename,
    /// The seal lock is held; `log` is not yet taken.
    InRename,
    /// The poison was checked and the rename has not run. The fence is
    /// held, so a poison waits.
    PoisonChecked,
    /// The active segment was renamed; the directory is not yet synced.
    Renamed,
    /// The directory was synced; the durable bound has not risen.
    DirSynced,
    /// The active segment was synced by a flush that captured no seal.
    Synced,
    /// The sync of the active segment failed; the log is not yet poisoned.
    SyncFailed,
    /// A spare's directory sync failed; the log is not yet poisoned.
    SpareSyncFailed,
    /// A spare segment was made and not yet handed to the log.
    SpareMade,
    /// A truncation or an epoch start holds its locks and has checked the
    /// poison. The fence is held, so a poison waits.
    CutChecked,
    /// A page read found an index missing and let the log's lock go; the
    /// load has not begun.
    IndexCold,
}

#[derive(Debug, Default)]
struct SealGate {
    held: std::collections::HashSet<SealStep>,
    reached: std::collections::HashMap<SealStep, u64>,
}

#[derive(Debug, Default)]
struct FsyncGate {
    held: bool,
    passes: u64,
}

/// Every gate a test can stop the store at.
#[derive(Debug, Default)]
pub(super) struct Gates {
    /// Stops fsyncs just before they start.
    fsync: (parking_lot::Mutex<FsyncGate>, parking_lot::Condvar),
    /// Fsyncs that reached the gate.
    at_fsync: AtomicU64,
    /// Stops a trim's unlinks just before they start.
    unlink: (parking_lot::Mutex<bool>, parking_lot::Condvar),
    /// Trims that reached the gate.
    at_unlink: AtomicU64,
    /// Stops a flush at a step of a seal.
    seal: (parking_lot::Mutex<SealGate>, parking_lot::Condvar),
}

impl Gates {
    /// Count `step` reached, and wait there while it is held.
    pub(super) fn park(&self, step: SealStep) {
        let (gate, opened) = &self.seal;
        let mut gate = gate.lock();
        *gate.reached.entry(step).or_default() += 1;
        opened.notify_all();
        while gate.held.contains(&step) {
            opened.wait(&mut gate);
        }
    }

    pub(super) fn hold_unlink(&self) {
        let (held, opened) = &self.unlink;
        let mut held = held.lock();
        self.at_unlink.fetch_add(1, Ordering::AcqRel);
        while *held {
            opened.wait(&mut held);
        }
    }

    pub(super) fn hold_fsync(&self) {
        let (gate, opened) = &self.fsync;
        let mut gate = gate.lock();
        self.at_fsync.fetch_add(1, Ordering::AcqRel);
        while gate.held && gate.passes == 0 {
            opened.wait(&mut gate);
        }
        gate.passes = gate.passes.saturating_sub(1);
    }

    fn hold_fsyncs(&self) {
        self.fsync.0.lock().held = true;
    }

    fn pass_fsyncs(&self, count: u64) {
        let (gate, opened) = &self.fsync;
        gate.lock().passes += count;
        opened.notify_all();
    }

    fn release_fsyncs(&self) {
        let (gate, opened) = &self.fsync;
        gate.lock().held = false;
        opened.notify_all();
    }

    fn fsyncs_started(&self) -> u64 {
        self.at_fsync.load(Ordering::Acquire)
    }

    fn hold_unlinks(&self) {
        *self.unlink.0.lock() = true;
    }

    fn release_unlinks(&self) {
        let (held, opened) = &self.unlink;
        *held.lock() = false;
        opened.notify_all();
    }

    fn unlinks_started(&self) -> u64 {
        self.at_unlink.load(Ordering::Acquire)
    }

    fn hold_seal(&self, step: SealStep) {
        self.seal.0.lock().held.insert(step);
    }

    fn release_seal(&self, step: SealStep) {
        let (gate, opened) = &self.seal;
        gate.lock().held.remove(&step);
        opened.notify_all();
    }

    fn release_seals(&self) {
        let (gate, opened) = &self.seal;
        gate.lock().held.clear();
        opened.notify_all();
    }

    fn seal_reached(&self, step: SealStep) -> u64 {
        self.seal.0.lock().reached.get(&step).copied().unwrap_or(0)
    }
}

impl FrameStore {
    /// Stop every fsync just before it starts, until [`Self::pass_fsyncs`]
    /// or [`Self::release_fsyncs`].
    pub(crate) fn hold_fsyncs(&self) {
        self.inner.gates.hold_fsyncs();
    }

    /// Let `count` held fsyncs through.
    pub(crate) fn pass_fsyncs(&self, count: u64) {
        self.inner.gates.pass_fsyncs(count);
    }

    pub(crate) fn release_fsyncs(&self) {
        self.inner.gates.release_fsyncs();
    }

    /// How many fsyncs have reached the point [`Self::hold_fsyncs`] stops at.
    pub(crate) fn fsyncs_started(&self) -> u64 {
        self.inner.gates.fsyncs_started()
    }

    /// Stop every purge's unlinks just before they start, after the log's
    /// lock is let go, until [`Self::release_unlinks`].
    pub(crate) fn hold_unlinks(&self) {
        self.inner.gates.hold_unlinks();
    }

    pub(crate) fn release_unlinks(&self) {
        self.inner.gates.release_unlinks();
    }

    /// How many purges have reached the point [`Self::hold_unlinks`] stops at.
    pub(crate) fn unlinks_started(&self) -> u64 {
        self.inner.gates.unlinks_started()
    }

    /// Stop every flush that reaches `step` of a seal, until
    /// [`Self::release_seals`].
    pub(crate) fn hold_seal(&self, step: SealStep) {
        self.inner.gates.hold_seal(step);
    }

    pub(crate) fn release_seal(&self, step: SealStep) {
        self.inner.gates.release_seal(step);
    }

    pub(crate) fn release_seals(&self) {
        self.inner.gates.release_seals();
    }

    /// How many times a flush reached `step`.
    pub(crate) fn seal_reached(&self, step: SealStep) -> u64 {
        self.inner.gates.seal_reached(step)
    }
}

mod tests;
