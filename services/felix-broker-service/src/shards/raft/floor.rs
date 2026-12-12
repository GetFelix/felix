//! Raft floors: the committed log id of every group this broker leads,
//! reported to the control plane so a later start of the group can be held
//! to it.
//!
//! One request per tick carries every led group whose commit moved since the
//! control plane last accepted it. A group stays owed until a 200 answers a
//! request that carried it, so a control plane that refused the writes (409
//! before its metadata level allows them) gets every led group, idle ones
//! included, on the first tick it accepts. Every [`REFRESH`] each led group
//! the control plane's feed does not show marked formed is owed again, idle
//! or not: a group formed before the control plane recorded the first-form
//! mark gets it from this report alone (#2794). So is one whose voters the
//! feed does not show yet, so a group idle across the upgrade to the level
//! that stores voters gets them recorded (#2905). A marked group with its
//! voters shown is sent only when its commit moves.

use felix_storage::log::Index;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;
use std::time::Duration;

use crate::cluster::credential::NodeCredential;
use felix_replication::controlplane_link::{ControlPlaneLink, RaftFloor};
use felix_replication::raft::LogPoint;
use tokio_util::sync::CancellationToken;

use super::{RaftShards, ShardKey};

/// How often the floors are reported.
pub(crate) const INTERVAL: Duration = Duration::from_secs(1);

/// How often every led group not yet marked formed is sent again though its
/// commit did not move. Slow on purpose: each accepted request is a
/// control-plane log entry.
pub(crate) const REFRESH: Duration = Duration::from_secs(30);

/// Most entries in one request. More wait for the next tick, so the first
/// report of a broker leading many groups stays within the control plane's
/// request size.
const MAX_BATCH: usize = 1024;

/// How long a report may take before the tick gives up on it.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// A group this broker leads, as one tick sees it.
#[derive(Debug, Clone)]
pub(crate) struct Led {
    pub(crate) key: ShardKey,
    pub(crate) incarnation: u64,
    /// The group epoch the copy proves (`super::proven_epoch`).
    pub(crate) epoch: u64,
    pub(crate) at: LogPoint,
    /// The group's voters, copy id by broker, when its membership is
    /// committed at `at` and not joint.
    pub(crate) voters: Option<BTreeMap<String, u64>>,
    /// The newest feed shows this group, at this incarnation and epoch,
    /// marked formed and with the voters this report carries, so a refresh
    /// skips it.
    pub(crate) formed: bool,
}

/// A led group's committed log id and the last one the control plane took.
#[derive(Debug, Clone)]
struct Entry {
    epoch: u64,
    at: LogPoint,
    voters: Option<BTreeMap<String, u64>>,
    acked: Option<(u64, LogPoint)>,
    formed: bool,
}

/// Reads the offset after a led group's entry: shard, incarnation, index.
pub(crate) type OffsetReader = Arc<dyn Fn(&ShardKey, u64, u64) -> Option<u64> + Send + Sync>;

/// The floors owed to the control plane, by shard and incarnation: a group
/// of a new incarnation is a different group with a floor of its own.
#[derive(Default)]
pub(crate) struct Floors {
    entries: BTreeMap<(ShardKey, u64), Entry>,
    /// Where a floor's next offset comes from. Asked only for the groups a
    /// batch carries: it can read the log, and most led groups are idle.
    offsets: Option<OffsetReader>,
    /// The last group a full batch carried. The next batch starts after it,
    /// so with more than [`MAX_BATCH`] groups moving every tick each one is
    /// still sent within a few ticks instead of the first ones every time.
    resume_after: Option<(ShardKey, u64)>,
}

impl Floors {
    /// Floors whose reports carry the next offset `offsets` reads.
    pub(crate) fn reading_offsets(offsets: OffsetReader) -> Self {
        Self {
            offsets: Some(offsets),
            ..Self::default()
        }
    }

    /// Take this tick's led groups. A group no longer in `led` is dropped,
    /// with whatever it still owed: it stopped here or stopped leading, and
    /// whoever leads it now reports. If it leads here again it starts owed.
    pub(crate) fn observe(&mut self, led: impl IntoIterator<Item = impl Into<Led>>) {
        let mut seen = BTreeMap::new();
        for Led {
            key,
            incarnation,
            epoch,
            at,
            voters,
            formed,
        } in led.into_iter().map(Into::into)
        {
            let acked = self
                .entries
                .remove(&(key.clone(), incarnation))
                .and_then(|entry| entry.acked);
            seen.insert(
                (key, incarnation),
                Entry {
                    epoch,
                    at,
                    voters,
                    acked,
                    formed,
                },
            );
        }
        self.entries = seen;
    }

    /// The groups whose commit the control plane has not taken yet, up to
    /// [`MAX_BATCH`], starting after the last group the previous full batch
    /// carried and wrapping around. Empty when nothing moved.
    pub(crate) fn batch(&mut self) -> Vec<RaftFloor> {
        let owed =
            |(_, entry): &(&(ShardKey, u64), &Entry)| entry.acked != Some((entry.epoch, entry.at));
        let picked: Vec<_> = match &self.resume_after {
            Some(last) => self
                .entries
                .range((Bound::Excluded(last.clone()), Bound::Unbounded))
                .chain(self.entries.range(..=last.clone()))
                .filter(owed)
                .take(MAX_BATCH)
                .collect(),
            None => self.entries.iter().filter(owed).take(MAX_BATCH).collect(),
        };
        let resume_after = (picked.len() == MAX_BATCH)
            .then(|| picked.last().map(|(key, _)| (*key).clone()))
            .flatten();
        let batch = picked
            .into_iter()
            .map(|((key, incarnation), entry)| RaftFloor {
                key: key.clone(),
                incarnation: *incarnation,
                epoch: entry.epoch,
                index: entry.at.index.get(),
                term: entry.at.term,
                next_offset: self
                    .offsets
                    .as_ref()
                    .and_then(|read| read(key, *incarnation, entry.at.index.get())),
                voters: entry.voters.clone(),
            })
            .collect();
        self.resume_after = resume_after;
        batch
    }

    /// Owe every tracked group not marked formed again, as if the control
    /// plane had never taken it. The next batches carry them all,
    /// [`MAX_BATCH`] at a time. A mark the feed has not shown, or one for
    /// another incarnation or epoch, leaves the group owed.
    pub(crate) fn owe_unformed(&mut self) {
        for entry in self.entries.values_mut().filter(|entry| !entry.formed) {
            entry.acked = None;
        }
    }

    /// The control plane took `batch`. An entry that moved since stays owed.
    pub(crate) fn accepted(&mut self, batch: &[RaftFloor]) {
        for floor in batch {
            if let Some(entry) = self
                .entries
                .get_mut(&(floor.key.clone(), floor.incarnation))
            {
                entry.acked = Some((
                    floor.epoch,
                    LogPoint {
                        term: floor.term,
                        index: Index::new(floor.index),
                    },
                ));
            }
        }
    }
}

/// Whether the feed shows a led group at `incarnation` and `epoch` marked
/// formed and with the `voters` its report carries, so a refresh skips it.
/// A group idle across the upgrade to the level that stores voters would
/// otherwise never have them recorded, and its set could not move (#2905).
pub(crate) fn settled(
    mark: Option<&crate::shards::watch::RaftFormed>,
    fed: Option<&crate::shards::watch::RaftVoters>,
    incarnation: u64,
    epoch: u64,
    voters: Option<&BTreeMap<String, u64>>,
) -> bool {
    mark.is_some_and(|mark| mark.incarnation == incarnation && mark.epoch == epoch)
        && voters.is_none_or(|voters| {
            fed.is_some_and(|fed| {
                fed.incarnation == incarnation && fed.epoch == epoch && fed.members == *voters
            })
        })
}

/// One tick: observe the led groups and send what is owed. Anything but a
/// 200 leaves it owed for the next tick.
pub(crate) async fn tick<L: ControlPlaneLink>(
    floors: &mut Floors,
    led: Vec<impl Into<Led>>,
    link: &L,
    node_id: &str,
    bearer: Option<&str>,
) {
    floors.observe(led);
    let batch = floors.batch();
    if batch.is_empty() {
        return;
    }
    let sent = tokio::time::timeout(
        REQUEST_TIMEOUT,
        link.report_raft_floors(bearer, node_id, &batch),
    )
    .await;
    match sent {
        Ok(Ok(answer)) if answer.status == reqwest::StatusCode::OK => floors.accepted(&batch),
        // A 409 is a control plane below the level that stores floors, and
        // a 404 one that predates them: both are retried until it takes them.
        Ok(Ok(answer)) => tracing::debug!(
            status = %answer.status,
            floors = batch.len(),
            "the control plane did not take the Raft floors; retrying"
        ),
        Ok(Err(err)) => {
            tracing::debug!(error = %err, "could not report the Raft floors; retrying")
        }
        Err(_) => tracing::debug!("the Raft floor report timed out; retrying"),
    }
}

/// Report `shards`' floors every [`INTERVAL`], and every led group not yet
/// marked formed every [`REFRESH`], until `stop`.
pub(crate) async fn run<L: ControlPlaneLink>(
    shards: Arc<RaftShards>,
    link: L,
    node_id: String,
    credential: Option<NodeCredential>,
    stop: CancellationToken,
) {
    let mut floors = Floors::reading_offsets({
        let shards = Arc::clone(&shards);
        Arc::new(move |key, incarnation, index| shards.led_next_offset(key, incarnation, index))
    });
    let mut every = tokio::time::interval(INTERVAL);
    every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut refreshed = tokio::time::Instant::now();
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = every.tick() => {}
        }
        if refreshed.elapsed() >= REFRESH {
            floors.owe_unformed();
            refreshed = tokio::time::Instant::now();
        }
        let bearer = credential.as_ref().map(|credential| credential.bearer());
        let report = tick(
            &mut floors,
            shards.led_floors(),
            &link,
            &node_id,
            bearer.as_deref().map(String::as_str),
        );
        tokio::select! {
            () = stop.cancelled() => return,
            () = report => {}
        }
    }
}

#[cfg(test)]
mod tests;
