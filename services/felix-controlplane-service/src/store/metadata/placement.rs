//! What placement reads and keeps: root sequences, placement
//! acknowledgements, the move pause and the lease.
use super::*;
use crate::store::MetadataStore;
use crate::store::memory::placement_ack_heard;
use crate::store::raft::command::{MetaCommand, MetaResponse};
use crate::store::raft::soft_state::LeaderRequest;
use crate::store::{ImportOutcome, PlacementLease};

impl MetadataStore {
    /// The highest root sequence `node_id`'s heartbeats carried, under the
    /// storage id they carried it for. `None` when none is held, which the
    /// broker's gate reads as no copy at all, never as a zero.
    pub async fn root_sequence(
        &self,
        node_id: &str,
    ) -> StoreResult<Option<crate::model::RootSequence>> {
        self.applied()?.root_sequence(node_id).await
    }

    /// Keep `heard` for `node_id` if it moves what is held
    /// ([`crate::model::RootSequence::moved_by`]). Returns whether it did.
    /// A group below the level that keeps roots keeps nothing, which leaves
    /// a broker that cannot vouch for its root by other means holding its
    /// Raft groups.
    pub async fn record_root_sequence(
        &self,
        node_id: &str,
        heard: crate::model::RootSequence,
    ) -> StoreResult<bool> {
        let held = self.applied()?.root_sequence(node_id).await?;
        if !crate::model::RootSequence::moved_by(held.as_ref(), &heard) {
            return Ok(false);
        }
        let level = self.port.group_level().await?;
        if level < ROOT_SEQUENCE_LEVEL {
            if self.root_sequence_unkept.first_at(level) {
                tracing::warn!(
                    level,
                    needed = ROOT_SEQUENCE_LEVEL,
                    "the metadata group is below the level that keeps brokers' root \
                     sequences, so none is kept; a broker restarted with a Raft data root \
                     and no run witness holds its Raft members until the group is upgraded",
                );
            }
            return Ok(false);
        }
        match self
            .port
            .propose(MetaCommand::RecordRootSequence {
                node_id: node_id.to_string(),
                heard,
            })
            .await?
        {
            MetaResponse::Unit => Ok(true),
            _ => Err(unexpected_shape("unit")),
        }
    }

    /// Every root sequence held, by node, for an export.
    pub async fn root_sequences(&self) -> StoreResult<Vec<(String, crate::model::RootSequence)>> {
        self.applied()?.root_sequences().await
    }

    /// The placement incarnation: 0 until a restore, and raised by every
    /// restore above both the incarnation it replaces and the backup's. See
    /// `docs/per-shard-raft.md`, "The restore incarnation".
    pub async fn placement_incarnation(&self) -> StoreResult<u64> {
        self.applied()?.placement_incarnation().await
    }

    /// Keep `heard` for `node_id` if it moves what is held
    /// ([`crate::model::PlacementAck::moved_by`]). Returns whether it did.
    pub async fn record_placement_ack(
        &self,
        node_id: &str,
        heard: crate::model::PlacementAck,
    ) -> StoreResult<bool> {
        let applied = self.applied()?;
        let current_process = match applied.get_node(node_id).await {
            Ok(node) => Some(node.status.incarnation),
            Err(StoreError::NotFound(_)) => None,
            Err(err) => return Err(err),
        };
        let current = applied.placement_incarnation().await?;
        if !placement_ack_heard(node_id, current_process, current, &heard) {
            return Ok(false);
        }
        let held = applied
            .placement_acks()
            .await?
            .into_iter()
            .find_map(|(node, ack)| (node == node_id).then_some(ack));
        if !crate::model::PlacementAck::moved_by(held.as_ref(), &heard) {
            return Ok(false);
        }
        if self.port.group_level().await? < PLACEMENT_INCARNATION_LEVEL {
            return Ok(false);
        }
        match self
            .port
            .propose(MetaCommand::RecordPlacementAck {
                node_id: node_id.to_string(),
                heard,
            })
            .await?
        {
            MetaResponse::Unit => Ok(true),
            _ => Err(unexpected_shape("unit")),
        }
    }

    /// Every placement acknowledgement held, by node.
    pub async fn placement_acks(&self) -> StoreResult<Vec<(String, crate::model::PlacementAck)>> {
        self.applied()?.placement_acks().await
    }

    /// Whether every broker in `brokers` has acknowledged the current
    /// placement incarnation. A Raft target write, its delivery and a copy
    /// delete go out only while this holds: a broker still on an older
    /// incarnation could take a target or delete issued before the restore
    /// as current. Only an acknowledgement from the process the node record
    /// holds counts, so a broker that registered again (its root perhaps
    /// wiped) is not counted at its predecessor's. A broker with none counts
    /// as 0, which is only enough before the first restore. An
    /// acknowledgement above the incarnation does not count; recording one
    /// raises the incarnation past it. The answer is this store's own copy:
    /// callers act on it only where that copy is current, as on the Raft
    /// leader after a confirmed read.
    pub async fn placement_acked_by(&self, brokers: &[String]) -> StoreResult<bool> {
        if self.acks_unproven().await {
            return Ok(false);
        }
        self.applied()?.placement_acked_by(brokers).await
    }

    /// [`Self::placement_acked_by`] over every registered broker, serving or
    /// not. A Raft target goes out on the assignment feed only while this
    /// holds.
    pub async fn placement_acked_by_all(&self) -> StoreResult<bool> {
        if self.acks_unproven().await {
            return Ok(false);
        }
        self.applied()?.placement_acked_by_all().await
    }

    /// The identity the metadata group recorded at formation. A standalone
    /// store has no group and forgets everything at restart.
    pub async fn group_identity(&self) -> StoreResult<crate::store::identity::GroupIdentity> {
        self.port.group_identity().await
    }

    /// Replace the whole store with `state`: an operator's restore, from the
    /// bootstrap listener only. [`StoreError::Conflict`] unless the store has
    /// never held anything or `overwrite` is set. A replicated store writes
    /// it on the leader alone and never forwards it, so no member relays a
    /// whole-store replacement for another.
    pub async fn import_state(
        &self,
        state: crate::store::export::ExportedState,
        overwrite: bool,
    ) -> StoreResult<ImportOutcome> {
        self.port.import_state(state, overwrite).await
    }

    /// Accept `members` as lost for this member's Raft floor block, so it
    /// serves leaders again past the failure tolerance; acknowledged writes
    /// held only by those members may be lost. From the bootstrap listener
    /// only. [`StoreError::Conflict`] when this member is not blocked, the
    /// waiver does not name every member it waits on, or the store has no
    /// floor.
    pub async fn waive_lost(
        &self,
        members: std::collections::BTreeSet<u64>,
        reason: String,
    ) -> StoreResult<()> {
        self.port.waive_lost(members, reason).await
    }

    /// Whether placement is paused: it starts no moves of its own, while
    /// moves in flight finish and an operator may still start one. Read by
    /// every instance's placement on every pass, so it lives in the store.
    pub async fn moves_paused(&self) -> StoreResult<bool> {
        self.applied()?.moves_paused().await
    }

    /// Pause or resume placement's moves. Setting the value it already has is
    /// not an error.
    pub async fn set_moves_paused(&self, paused: bool) -> StoreResult<()> {
        writes::set_moves_paused(self.port(), paused).await
    }

    /// The placement token: advanced by every placement write, and by every
    /// change of lease holder. See [`MetadataStore::put_shard_assignment_if`].
    pub async fn placement_token(&self) -> StoreResult<u64> {
        self.applied()?.placement_token().await
    }

    /// Take or renew the placement lease for `holder`, until `ttl_millis` from
    /// now by the store's clock. `None` while another holder's lease is
    /// unexpired.
    ///
    /// The lease decides which instance runs placement's timed passes, so
    /// several instances do not plan the same moves over and over. It is not
    /// what keeps them safe: the token is. A new holder advances it, so an
    /// ex-holder that paused past its lease finds its next write fenced.
    ///
    /// Under Raft the metadata leader judges expiry by its own clock, and a
    /// new leader waits out a full `ttl_millis` for the recorded holder.
    pub async fn acquire_placement_lease(
        &self,
        holder: &str,
        ttl_millis: u64,
    ) -> StoreResult<Option<PlacementLease>> {
        match self
            .port
            .ask_leader(LeaderRequest::AcquirePlacementLease {
                holder: holder.to_string(),
                ttl_millis,
            })
            .await?
        {
            Some(MetaResponse::PlacementLease { token, taken }) => {
                Ok(Some(PlacementLease { token, taken }))
            }
            Some(MetaResponse::NoPlacementLease) => Ok(None),
            Some(_) => Err(unexpected_shape("placement lease")),
            // Only the leader can judge expiry: the log holds no renewals, so
            // a take proposed from here could make a second holder.
            None => Err(StoreError::Unexpected(anyhow::anyhow!(
                "the raft leader does not judge the placement lease"
            ))),
        }
    }

    /// Give up the lease if `holder` has it, so another instance takes over
    /// without waiting for it to expire.
    pub async fn release_placement_lease(&self, holder: &str) -> StoreResult<()> {
        self.port
            .ask_leader(LeaderRequest::ReleasePlacementLease {
                holder: holder.to_string(),
            })
            .await
            .map(|_| ())
    }
}
