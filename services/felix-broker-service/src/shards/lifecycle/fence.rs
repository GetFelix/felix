//! The check a write makes on a cluster member right before it claims its
//! place in the log, and again before it is answered.
//!
//! A write can wait in a queue after admission, so admission alone does not
//! say this broker still serves the shard. The Raft engine's memory group is
//! the gate for an in-memory shard: it reads the broker's lease and the
//! generation itself. Anything else on a cluster member is refused, because
//! the Raft engine runs every shard it has and a router-less broker has no
//! lease to check.

use felix_replication::engine::CommitError;

use crate::shards::ShardKey;
use crate::shards::routing::IngressRouter;

/// Check a write about to claim its place in `key`'s log.
///
/// Always `Ok` on a single-node broker: no router, so nothing to refuse. A
/// cluster member with no shard to name, or none its engine serves in memory,
/// refuses.
pub fn enter(ingress: Option<&IngressRouter>, key: Option<&ShardKey>) -> Result<(), Fenced> {
    match (ingress, key) {
        (None, _) => Ok(()),
        // Refused here only with the reason the memory group would give, so a
        // client sees the same answer.
        (Some(ingress), Some(key)) if let Some(reads) = ingress.engine_memory_reads(key) => {
            match reads {
                Ok(_) => Ok(()),
                Err(felix_replication::raft::MemoryRefusal::LeaseLapsed) => {
                    Err(Fenced::LeaseLapsed)
                }
                Err(_) => Err(Fenced::NotServing),
            }
        }
        (Some(_), _) => Err(Fenced::NotServing),
    }
}

/// Refuse a successful `result` for a write if the lease lapsed since the
/// claim (see [`IngressRouter::answer_lease`]). Called right before the answer
/// goes out. Nothing to check on a single-node broker.
pub fn answer<T, E: From<Fenced> + From<CommitError>>(
    ingress: Option<&IngressRouter>,
    key: Option<&ShardKey>,
    result: Result<T, E>,
) -> Result<T, E> {
    let (Some(ingress), Some(_), Ok(_)) = (ingress, key, &result) else {
        return result;
    };
    // The claim checked the lease, but the write can take any time to become
    // durable. A broker that lost the lease meanwhile may already have been
    // replaced, and the new owner's history does not hold this write.
    ingress.answer_lease()?;
    result
}

/// [`IngressRouter::answer_lease`] for a write about to be acknowledged, on a
/// path that has no abandon mark to read. Nothing to check on a single-node
/// broker.
pub(crate) fn answer_lease(ingress: Option<&IngressRouter>) -> Result<(), CommitError> {
    ingress.map_or(Ok(()), IngressRouter::answer_lease)
}

/// A write refused at its claim. Nothing was written, so it is safe to send
/// again, to this broker once it holds the lease or to the shard's new owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fenced {
    /// The shard stopped serving here, or never was, at the write's generation.
    NotServing,
    /// This broker's lease lapsed: another broker may be leading the shard.
    LeaseLapsed,
}

impl std::fmt::Display for Fenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotServing => write!(
                f,
                "shard is not servable here: this broker stopped serving it after the write was admitted"
            ),
            Self::LeaseLapsed => write!(
                f,
                "lease lapsed: this broker may no longer lead the shard, so it commits no writes until the lease is renewed"
            ),
        }
    }
}

impl std::error::Error for Fenced {}
