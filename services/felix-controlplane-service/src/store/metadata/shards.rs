//! Shard assignments and the epochs of their Raft groups.
use super::*;
use crate::model::{ShardAssignment, ShardAssignmentChange, ShardKey};
use crate::store::MetadataStore;
use crate::store::raft::command::MetaResponse;
use crate::store::raft::soft_state::LeaderRequest;
use crate::store::{AssignmentWrite, ChangeSet, Page, PageRequest, Snapshot};

impl MetadataStore {
    /// Write the assignment for one shard, replacing whatever it had.
    ///
    /// The caller supplies the assignment; the store owns `generation` and
    /// increments it on every write, so a broker reporting against a generation
    /// it read earlier can be told it is stale.
    ///
    /// Rejects a shard outside the stream's shard count, a leader or replica
    /// that is not a registered node, and a state transition the model
    /// disallows. Referential integrity is checked here rather than left to the
    /// database because the node reference deliberately has no foreign key --
    /// see [`MetadataStore::delete_node`].
    pub async fn put_shard_assignment(
        &self,
        assignment: ShardAssignment,
    ) -> StoreResult<ShardAssignment> {
        writes::put_shard_assignment(self.port(), assignment).await
    }

    /// [`MetadataStore::put_shard_assignment`], but only if the shard is
    /// still at `expected_generation` (`None`: still has no assignment).
    ///
    /// Placement writes through this. Every instance may run it, each deciding
    /// from its own read, and an unconditional write planned from an old read
    /// can undo a newer step -- a fence written after the cut-over it preceded
    /// hands the shard back to a leader missing writes the new one acknowledged.
    ///
    /// A changed shard is [`AssignmentWrite::Stale`], not an error: nothing is
    /// written, and the caller re-plans from a fresh read. It is checked before
    /// the state transition, so a stale write is reported as stale rather than
    /// as a transition the model disallows.
    ///
    /// It is also fenced: it lands only if the placement token is still
    /// `fence`, and landing advances the token by one. A generation guards one
    /// shard, but the move limits are about all of them, and two writers that
    /// each read a free slot would otherwise start moves on two different
    /// shards. The caller reads [`MetadataStore::placement_token`] before
    /// it reads anything it decides from, and a write that finds another
    /// placement write since is [`AssignmentWrite::Fenced`]. Checked before the
    /// generation, under the same lock or log entry as the write.
    pub async fn put_shard_assignment_if(
        &self,
        assignment: ShardAssignment,
        expected_generation: Option<u64>,
        fence: u64,
    ) -> StoreResult<AssignmentWrite> {
        self.put_shard_assignment_at_least(assignment, expected_generation, fence, 0)
            .await
    }

    /// [`MetadataStore::put_shard_assignment_if`], written at `at_least`
    /// when that is above the next generation. 0 is the next generation.
    ///
    /// Placement names a leader past a newer ballot its own copy holds this
    /// way (`MoveStep::SetUnknown`). [`StoreError::Conflict`] when `at_least`
    /// is more than the election window past the
    /// shard's generation, as for an adoption. Under Raft it needs metadata
    /// level 28 on every member, and below it the write takes the next
    /// generation instead.
    pub async fn put_shard_assignment_at_least(
        &self,
        assignment: ShardAssignment,
        expected_generation: Option<u64>,
        fence: u64,
        at_least: u64,
    ) -> StoreResult<AssignmentWrite> {
        writes::put_shard_assignment_at_least(
            self.port(),
            assignment,
            expected_generation,
            fence,
            at_least,
        )
        .await
    }

    /// Order the seal that starts a stream shard's switch to Raft, if the
    /// shard is still at `expected_generation`: its leader and set are
    /// named again at the next generation with a seal order
    /// ([`crate::model::ShardSwitch`]). The leader fences as for any
    /// promotion but leaves the shard closed, and reports the seal.
    ///
    /// [`StoreError::Conflict`] when the shard cannot be sealed
    /// ([`ShardAssignment::can_seal`]). Not fenced by the placement token:
    /// it starts no move, and a placement write planned from an older read
    /// is stale. Under Raft it needs metadata level 34 on every member, and
    /// is refused below it.
    pub async fn seal_shard(
        &self,
        key: &ShardKey,
        expected_generation: u64,
    ) -> StoreResult<AssignmentWrite> {
        writes::seal_shard(self.port(), key, expected_generation).await
    }

    /// Record `report` as the shard's switch to Raft: its engine, its base
    /// and its voters, in one write. A compare-and-swap on the seal order:
    /// it lands only while the order of `report.generation` stands at the
    /// shard's generation with no report recorded, so one report wins a
    /// generation and a seal that was given up never switches the shard.
    /// The write keeps the generation, the seal's.
    ///
    /// `sealer` is the node reporting, and is part of the compare: a report
    /// from any node but the one the order names is a
    /// [`StoreError::Conflict`], whatever the caller read before.
    ///
    /// [`AssignmentWrite::Stale`] when the seal no longer stands. The report
    /// already recorded, sent again, is answered as written.
    /// [`StoreError::Conflict`] for a report whose voters cannot be the
    /// shard's ([`crate::model::SealReport::names_voters_of`]). Level 34,
    /// as for [`Self::seal_shard`].
    pub async fn accept_seal_report(
        &self,
        key: &ShardKey,
        report: crate::model::SealReport,
        sealer: &str,
    ) -> StoreResult<AssignmentWrite> {
        writes::accept_seal_report(self.port(), key, report, sealer).await
    }

    /// Give up the seal standing at `generation`: the shard's leader and
    /// set are named again at the next generation without a seal order,
    /// which opens the hybrid again. The same compare as
    /// [`Self::accept_seal_report`], so a give-up never lands beside a
    /// recorded report. [`AssignmentWrite::Stale`] when no seal stands at
    /// `generation`, [`StoreError::Conflict`] when `sealer` is not the node
    /// the order names. Level 34.
    pub async fn give_up_seal(
        &self,
        key: &ShardKey,
        generation: u64,
        sealer: &str,
    ) -> StoreResult<AssignmentWrite> {
        writes::give_up_seal(self.port(), key, generation, sealer).await
    }

    pub async fn get_shard_assignment(&self, key: &ShardKey) -> StoreResult<ShardAssignment> {
        self.applied()?.get_shard_assignment(key).await
    }

    /// The shard-assignment feed's `next_seq`, read no earlier than every
    /// write acknowledged before the call, so every change committed by then
    /// has a lower seq. `None` from a Raft leader that predates the read.
    pub async fn confirmed_shard_assignment_head(&self) -> StoreResult<Option<u64>> {
        match self
            .port
            .ask_leader(LeaderRequest::ShardAssignmentHead)
            .await?
        {
            Some(MetaResponse::AssignmentHead { next_seq }) => Ok(Some(next_seq)),
            Some(_) => Err(unexpected_shape("assignment head")),
            None => Ok(None),
        }
    }

    /// Every assignment, ordered by stream then shard.
    pub async fn list_shard_assignments(&self) -> StoreResult<Vec<ShardAssignment>> {
        self.applied()?.list_shard_assignments().await
    }

    /// Assignments ordered by tenant, namespace, kind, name, then shard, one
    /// page at a time; only those `leader` leads when it is set.
    pub async fn list_shard_assignments_page(
        &self,
        leader: Option<&str>,
        page: PageRequest<ShardKey>,
    ) -> StoreResult<Page<ShardAssignment>> {
        self.applied()?
            .list_shard_assignments_page(leader, page)
            .await
    }

    /// Assignments a node currently leads. The question placement asks when a
    /// node fails or is drained.
    pub async fn list_shard_assignments_for_node(
        &self,
        node_id: &str,
    ) -> StoreResult<Vec<ShardAssignment>> {
        self.applied()?
            .list_shard_assignments_for_node(node_id)
            .await
    }

    /// Remove one assignment, leaving the shard unowned. Refused with
    /// [`StoreError::Conflict`] for a shard that switched to Raft, which only
    /// deleting its stream removes.
    pub async fn delete_shard_assignment(&self, key: &ShardKey) -> StoreResult<()> {
        writes::delete_shard_assignment(self.port(), key).await
    }

    pub async fn shard_assignment_snapshot(&self) -> StoreResult<Snapshot<ShardAssignment>> {
        self.applied()?.shard_assignment_snapshot().await
    }

    /// Each shard's first assignment still in the retained change log, as
    /// `(key, incarnation, generation)`: the assignment written when the
    /// store had none for the shard, at an incarnation above 0. A snapshot
    /// marks an item found here so a broker learning it there knows nothing
    /// came before it, as the `assigned` change tells a watching one. One
    /// evicted from the log is not listed, and its item is not marked.
    pub async fn first_shard_assignments(&self) -> StoreResult<Vec<(ShardKey, u64, u64)>> {
        self.applied()?.first_shard_assignments().await
    }

    /// For each shard, the assignment the retained change log shows right
    /// before its current one: the payload of the change before the one that
    /// wrote it, when both are assignments. A snapshot carries it so a broker
    /// that learns the shard there can tell the set its generation leaves,
    /// as a watching broker tells it from the change it saw before (#2024).
    /// None for a shard whose earlier change was evicted, or was an
    /// unassignment.
    pub async fn previous_shard_assignments(&self) -> StoreResult<Vec<ShardAssignment>> {
        self.applied()?.previous_shard_assignments().await
    }

    pub async fn shard_assignment_changes(
        &self,
        since: u64,
    ) -> StoreResult<ChangeSet<ShardAssignmentChange>> {
        self.applied()?.shard_assignment_changes(since).await
    }

    /// Changes each time a shard assignment change is recorded on this
    /// instance, by any writer: a long-poll on `shard_assignment_changes`
    /// waits on it instead of re-reading. Subscribe before reading, so a
    /// change landing between the read and the wait still wakes it.
    pub async fn watch_shard_assignment_changes(&self) -> tokio::sync::watch::Receiver<u64> {
        // Not gated: a member still replaying wakes its waiters as it catches
        // up, and their reads then answer.
        self.applied_state().watch_shard_assignment_changes().await
    }

    /// Keep `copy_id` as the Raft copy `node_id` holds for the shard at
    /// `key`, and write the shard's next target if that completes or
    /// changes it (`ShardAssignment::settle_raft_target`). Returns
    /// whether anything changed; the id already held is a no-op.
    ///
    /// `shard_incarnation` is the stream incarnation of the copy's group.
    /// With it a shard that started on Raft takes ids too: a durable
    /// stream's shard on a cluster whose engine is Raft, with no switch
    /// record. Without it only a shard that switched from the hybrid does.
    ///
    /// [`StoreError::Conflict`] when the shard is not on Raft as above,
    /// `shard_incarnation` is not the shard's incarnation,
    /// `node_id` is not in its set, or the write would move the target while
    /// some registered broker has not acknowledged the current placement
    /// incarnation, or `node_registered_at_millis` and `node_incarnation`
    /// are not `node_id`'s current registration. Both, because a node
    /// registered again after a delete restarts at incarnation 0. Decided
    /// against the record it lands on. Level 36, and 41 with
    /// `shard_incarnation`.
    ///
    /// `group_epoch` is the group epoch the copy runs. From level 47 a
    /// report whose epoch (0 when absent) is not the shard's
    /// `PlacedInEpoch::epoch` is a [`StoreError::Conflict`] (#2882), and the
    /// epoch's first target is kept as its seed
    /// (`ShardAssignment` raft seed). Level 47 with
    /// `group_epoch`.
    #[allow(clippy::too_many_arguments)]
    pub async fn record_raft_copy_id(
        &self,
        key: &ShardKey,
        node_id: &str,
        node_registered_at_millis: u64,
        node_incarnation: u64,
        copy_id: u64,
        shard_incarnation: Option<u64>,
        group_epoch: Option<u64>,
    ) -> StoreResult<bool> {
        writes::record_raft_copy_id(
            self.port(),
            key,
            node_id,
            node_registered_at_millis,
            node_incarnation,
            copy_id,
            shard_incarnation,
            group_epoch,
        )
        .await
    }

    /// Record a down voter's Raft copy id from reported voters only if the
    /// node has not yet reported a copy id on the shard (#3322). Refused
    /// below metadata level 71 or when a copy id is already recorded for
    /// `node_id`.
    #[allow(clippy::too_many_arguments)]
    pub async fn vouch_raft_copy_id(
        &self,
        key: &ShardKey,
        node_id: &str,
        node_registered_at_millis: u64,
        node_incarnation: u64,
        copy_id: u64,
        shard_incarnation: Option<u64>,
        group_epoch: Option<u64>,
    ) -> StoreResult<bool> {
        writes::vouch_raft_copy_id(
            self.port(),
            key,
            node_id,
            node_registered_at_millis,
            node_incarnation,
            copy_id,
            shard_incarnation,
            group_epoch,
        )
        .await
    }

    /// Whether the metadata group is at or above level 72 (`JOINT_TOP_UP_LEVEL`),
    /// or this store is standalone, so formed-set changes keep at least half of
    /// reported voters instead of half of the next set (#3296).
    pub async fn allows_joint_top_up(&self) -> bool {
        !self.port().in_group()
            || self
                .port()
                .cluster_version_if_known()
                .await
                .is_some_and(|level| level >= crate::store::raft::JOINT_TOP_UP_LEVEL)
    }

    /// Raise each reported shard's offset floor
    /// (`ShardAssignment` raft floor) where the report is
    /// above it, and return how many moved. Decided per entry against the
    /// record it lands on ([`crate::model::ShardAssignment::raise_raft_floor`]):
    /// an entry for a missing shard, a shard not on Raft, another stream
    /// incarnation or reform epoch, or a lower term is skipped on its own,
    /// so one stale entry never costs the batch.
    ///
    /// [`StoreError::Conflict`] for the whole batch when a control-plane
    /// member is below metadata level 38 or its level is unknown.
    pub async fn record_raft_floors(
        &self,
        node_id: &str,
        floors: Vec<crate::model::RaftFloorReport>,
    ) -> StoreResult<u32> {
        writes::record_raft_floors(self.port(), node_id, floors).await
    }

    /// Start the next epoch of `key`'s Raft group from a re-form plan, by
    /// compare and swap on the group epoch, and answer the shard as
    /// written. The new `placed` record, the base, the voters as the
    /// epoch's seed and an empty ordered list land in one write, which the
    /// shard feed carries to the brokers.
    ///
    /// [`StoreError::Conflict`] when the shard moved past the plan (another
    /// incarnation or epoch, or a floor raised after it), when the base
    /// would give out an offset again, and on a Raft store below metadata
    /// level 51. See `docs/per-shard-raft.md`, "Re-forming a group".
    pub async fn start_reformed_epoch(
        &self,
        key: &ShardKey,
        start: crate::model::ReformEpochStart,
    ) -> StoreResult<ShardAssignment> {
        writes::start_reformed_epoch(self.applied_state(), self.port(), key, start).await
    }

    /// Start the next epoch of `key`'s Raft group for a group of one, on the
    /// word of `node_id`, the broker that holds its only copy, and answer
    /// the shard as written. The control plane checks in the same apply as
    /// the epoch compare and swap that the group is alone on `node_id`: a
    /// replication factor of 1, only `node_id` placed, ordered and seeded,
    /// no set change or move in flight, and `node_id` not declared dead.
    /// The plan the broker made with the alone rules must name `node_id`
    /// alone (voters and starts, no dead).
    ///
    /// A request the shard already holds the result of answers the record
    /// without a second write. [`StoreError::Conflict`] when the group is
    /// not alone, when the shard moved past the plan (as for
    /// [`Self::start_reformed_epoch`]), and on a Raft store below metadata
    /// level 55. See `docs/per-shard-raft.md`, "A standalone broker
    /// re-forms itself".
    pub async fn start_alone_epoch(
        &self,
        key: &ShardKey,
        node_id: &str,
        start: crate::model::ReformEpochStart,
    ) -> StoreResult<ShardAssignment> {
        writes::start_alone_epoch(self.applied_state(), self.port(), key, node_id, start).await
    }

    /// Give up the log of `key`'s Raft group and start its next epoch empty
    /// on `start.leader`, by compare and swap on the incarnation, epoch and
    /// generation, and answer the shard as written. Every broker placed in
    /// the epoch must be dead by the store's own records at the write
    /// ([`Self::dead_nodes`]). The new assignment, the next
    /// `placed` record and the empty base with its first index land in one
    /// write, before any broker can start the epoch.
    ///
    /// A request the shard already holds the result of answers the record
    /// without a second write. [`StoreError::Conflict`] when a placed broker
    /// is not declared dead, when the shard moved past the request, and on
    /// a Raft store below metadata level 56. See `docs/per-shard-raft.md`,
    /// "Abandoning a lost group".
    pub async fn abandon_raft_epoch(
        &self,
        key: &ShardKey,
        start: crate::model::AbandonEpochStart,
    ) -> StoreResult<ShardAssignment> {
        writes::abandon_raft_epoch(self.port(), key, start).await
    }
}
