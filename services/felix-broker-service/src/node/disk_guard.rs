//! Watches the free space under the durable root, warns when it is low, and
//! has the broker refuse new data below the operator's reserve.
//!
//! See `docs/broker-config.md`, "Disk reserve".

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use felix_broker::{Broker, DiskRoom, StorageGuard};
use felix_storage::disk_space::DiskSpace;
use tokio_util::sync::CancellationToken;

use crate::observability::storage_refusals::Refusals;

const CHECK_EVERY: Duration = Duration::from_secs(1);
/// How often a disk that stays low is logged again.
const WARN_EVERY: Duration = Duration::from_secs(60);
/// The broker warns below the smaller of a twentieth of the volume and this.
const MAX_WARN_BELOW: u64 = 5 * 1024 * 1024 * 1024;

/// Bytes free on the volume of a durable root, by `root`.
const FREE_BYTES: &str = "felix_storage_disk_free_bytes";
/// 1 while a durable root's volume is low on space, by `root`.
const LOW: &str = "felix_storage_disk_low";

/// Look at `broker`'s durable root now and then once a second until `stop`.
/// A broker with no durable storage has nothing to watch.
///
/// The first look is made before this returns, so a broker that starts on a
/// low disk takes no write first. With `reserve` set, a root whose free space
/// cannot be read is an error: the operator asked for a guard there is no way
/// to give.
pub(super) fn start(broker: &Broker, reserve: u64, stop: &CancellationToken) -> Result<()> {
    let guard = broker.storage_guard();
    let refusals = Refusals::default();
    guard.observe_refusals(move |tenant, limit| refusals.record(tenant, limit));
    let Some(storage) = broker.durable_storage() else {
        return Ok(());
    };
    let root = storage.root().to_path_buf();
    let mut watch = Watch::new(root.clone(), reserve, Arc::clone(guard));
    match DiskSpace::of(&root) {
        Ok(space) => {
            ensure!(
                can_lift(reserve, space),
                "FELIX_DISK_RESERVE_BYTES is {reserve}, so a refusal ends once {} bytes are free, \
                 but the volume of {} has at most {} for this broker. Set a smaller reserve",
                lifts_at(reserve),
                root.display(),
                space.usable,
            );
            watch.saw(space);
        }
        Err(err) if reserve > 0 => {
            return Err(err).with_context(|| {
                format!(
                    "read the free space of {}, which FELIX_DISK_RESERVE_BYTES needs",
                    root.display()
                )
            });
        }
        Err(err) => {
            tracing::warn!(root = %root.display(), error = %err, "cannot watch the free disk space");
            return Ok(());
        }
    }
    let stop = stop.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(CHECK_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        while stop.run_until_cancelled(tick.tick()).await.is_some() {
            let dir = root.clone();
            // The call can block on a slow volume.
            let read = tokio::task::spawn_blocking(move || DiskSpace::of(&dir));
            match read.await {
                Ok(Ok(space)) => watch.saw(space),
                // The last answer stands: guessing either way could refuse a
                // healthy broker's writes or fill its disk.
                Ok(Err(err)) => watch.missed(&err),
                Err(_) => return,
            }
        }
    });
    Ok(())
}

/// What the last look found, and when the operator last heard of it.
struct Watch {
    root: PathBuf,
    label: String,
    reserve: u64,
    guard: Arc<StorageGuard>,
    warned: Option<tokio::time::Instant>,
}

impl Watch {
    fn new(root: PathBuf, reserve: u64, guard: Arc<StorageGuard>) -> Self {
        Self {
            label: root.display().to_string(),
            root,
            reserve,
            guard,
            warned: None,
        }
    }

    fn saw(&mut self, space: DiskSpace) {
        let before = self.guard.disk_room();
        let room = judge(before, space.free, self.reserve);
        self.guard.set_disk_room(room);
        let low = room != DiskRoom::Enough || space.free < warn_below(space.total);
        metrics::gauge!(FREE_BYTES, "root" => self.label.clone()).set(space.free as f64);
        metrics::gauge!(LOW, "root" => self.label.clone()).set(f64::from(u8::from(low)));

        let root = self.root.display();
        let (free, reserve) = (space.free, self.reserve);
        match (before, room) {
            (DiskRoom::Enough, DiskRoom::Low | DiskRoom::HalfGone) => tracing::error!(
                %root, free, reserve, resumes_at = lifts_at(reserve),
                "the disk is below FELIX_DISK_RESERVE_BYTES: refusing new data until space is freed"
            ),
            (DiskRoom::Low | DiskRoom::HalfGone, DiskRoom::Enough) => tracing::info!(
                %root, free, reserve,
                "the disk is above its reserve again: taking new data"
            ),
            _ => {}
        }
        if room == DiskRoom::HalfGone && before != DiskRoom::HalfGone {
            tracing::error!(
                %root, free, reserve,
                "half of the disk reserve is gone: consumer group polls, discards and deletes are \
                 refused too"
            );
        }
        if !low {
            self.warned = None;
        } else if self
            .warned
            .is_none_or(|warned| warned.elapsed() >= WARN_EVERY)
        {
            self.warned = Some(tokio::time::Instant::now());
            tracing::warn!(
                %root, free, total = space.total, reserve,
                "the disk is low on space; a full disk stops this broker's shards"
            );
        }
    }

    fn missed(&mut self, err: &std::io::Error) {
        if self
            .warned
            .is_none_or(|warned| warned.elapsed() >= WARN_EVERY)
        {
            self.warned = Some(tokio::time::Instant::now());
            tracing::warn!(root = %self.root.display(), error = %err, "cannot read the free disk space");
        }
    }
}

fn warn_below(total: u64) -> u64 {
    (total / 20).min(MAX_WARN_BELOW)
}

/// The free space a refusal below `threshold` ends at. Higher than where it
/// began, because other tenants' writes would otherwise make it flap.
fn lifts_at(threshold: u64) -> u64 {
    threshold.saturating_add(threshold / 4)
}

/// Whether a refusal below `reserve` can end: some space is kept for root, so
/// the broker never sees the whole volume free.
fn can_lift(reserve: u64, space: DiskSpace) -> bool {
    lifts_at(reserve) <= space.usable
}

/// How much room `free` bytes leave of `reserve`, given what the last look
/// said. No reserve is always enough.
fn judge(before: DiskRoom, free: u64, reserve: u64) -> DiskRoom {
    let below = |threshold: u64, refusing: bool| {
        free < match refusing {
            true => lifts_at(threshold),
            false => threshold,
        }
    };
    if below(reserve / 2, before == DiskRoom::HalfGone) {
        DiskRoom::HalfGone
    } else if below(reserve, before != DiskRoom::Enough) {
        DiskRoom::Low
    } else {
        DiskRoom::Enough
    }
}

#[cfg(test)]
mod tests;
