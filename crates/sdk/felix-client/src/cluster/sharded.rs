//! Every shard of a stream or cache, read as one thing.
//!
//! A subscription, a consumer group and a cache watch each read **one**
//! shard, and a stream's shards can have different owners. These open one per
//! shard, each following its own redirect, and merge what comes back, without
//! pretending the result has an order across shards that it does not.

mod group;
mod subscription;
mod watch;

pub use group::{ShardedGroup, ShardedGroupRecord};
pub use subscription::{Missed, ShardError, ShardEvent, ShardedSubscription};
pub use watch::{ShardedCacheWatch, ShardedCacheWatchItem};

pub(crate) use subscription::subscribe_sharded;
pub(crate) use watch::watch_sharded;

use std::collections::BTreeMap;

use felix_wire::RetryClass;

/// Where a sharded consumer had reached, one offset per shard.
///
/// `Event.offset` is per shard, so a single number cannot describe the position
/// of a consumer reading several. This is the shape a resume actually needs.
///
/// A shard is absent when nothing has been delivered from it yet, which resumes
/// that shard at the position the original call asked for rather than at zero.
pub type ShardOffsets = BTreeMap<u32, u64>;

/// Which shard failed to open, when its task got far enough to say, and why.
type OpenFailure = (Option<u32>, anyhow::Error);

/// The error for `what` when some shards could not be opened.
///
/// One shard's error stays the cause, so a caller can match on its type. An
/// error that trying again cannot mend is chosen over one that it can.
fn open_failed(what: String, mut failures: Vec<OpenFailure>) -> anyhow::Error {
    let name = |shard: Option<u32>| match shard {
        Some(shard) => format!("shard {shard}"),
        None => "a shard's open task".to_string(),
    };
    let chosen = failures
        .iter()
        .position(|(_, err)| is_final(err))
        .unwrap_or(0);
    let (shard, cause) = failures.remove(chosen);
    let mut what = what;
    for (shard, err) in failures {
        what += &format!("; {}: {err:#}", name(shard));
    }
    cause.context(name(shard)).context(what)
}

fn is_final(err: &anyhow::Error) -> bool {
    super::retry::is_terminal(err)
        || err
            .downcast_ref::<crate::BrokerError>()
            .is_some_and(|broker| broker.retry == RetryClass::Fatal)
}

#[cfg(test)]
mod tests;
