//! The metadata state machine: the in-memory store, driven by commands.
//!
//! This is the application half of the Raft seam
//! ([`crate::raft::AppStateMachine`]), exactly as the design promised: no
//! new state container, just [`InMemoryStore`] — already implementing every
//! store trait, already contract-tested — fed committed
//! [`MetaCommand`]s in log order. Its snapshot is the store's deterministic
//! export, so two replicas that applied the same log serialize
//! byte-identical state; the harness in `state_machine/tests.rs` holds it
//! to that.
//!
//! Nothing here consults a clock or generates a value: heartbeat and expiry
//! commands carry their timestamps, bootstrap carries its candidate keys.
//! If a command cannot be decoded — a newer envelope version, an unknown
//! operation — the answer is a [`MetaError::Unsupported`](super::command::MetaError::Unsupported) *response*,
//! identical on every replica running this build. A newer leader that did
//! apply it has moved on without this member, which is why the upgrade order
//! in `docs/metadata-raft-design.md` matters and why the event is counted.
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::raft::AppStateMachine;

use crate::store::memory::InMemoryStore;
use crate::store::raft::command::{
    MetaCommand, MetaResult, decode_command_with_level, encode_result,
};

/// How many applied request ids to remember.
///
/// Bounds what a retry can be answered from. It only has to outlive one
/// write's budget -- `RaftStore::write` gives up after `write_timeout`, so an
/// id older than the commands applied since then can never be re-proposed by
/// anyone still waiting. A few thousand is far past that on any real load and
/// costs a few hundred kilobytes.
///
/// Evicted in apply order rather than by age: every replica applies the same
/// log in the same order, so the same ids are forgotten at the same point.
/// A clock-based bound would not be deterministic, and a state machine whose
/// replicas disagree is worse than one that forgets early.
const APPLIED_IDS_KEPT: usize = 4096;

/// Responses to the writes already applied, by request id.
///
/// A retry re-proposes a command that may have committed; this is what lets it
/// be answered with what that command actually returned rather than with the
/// conflict its effect now produces (#529).
#[derive(Default, Clone, Serialize, Deserialize)]
pub(super) struct AppliedIds {
    /// Apply order, for deterministic eviction.
    pub(super) order: VecDeque<String>,
    /// Ordered, because this is serialized into the snapshot and two replicas
    /// must produce byte-identical ones -- a `HashMap` here would serialize in
    /// arbitrary order and show up as replicas disagreeing. The determinism
    /// harness in this module's tests is what catches that.
    pub(super) responses: BTreeMap<String, Vec<u8>>,
}

impl AppliedIds {
    fn get(&self, rid: &str) -> Option<&Vec<u8>> {
        self.responses.get(rid)
    }

    fn insert(&mut self, rid: String, response: Vec<u8>) {
        if self.responses.insert(rid.clone(), response).is_none() {
            self.order.push_back(rid);
        }
        while self.order.len() > APPLIED_IDS_KEPT {
            if let Some(evicted) = self.order.pop_front() {
                self.responses.remove(&evicted);
            }
        }
    }
}

/// What a snapshot carries: the store's state, and the ids applied into it.
///
/// A wrapper rather than a field on the store's exported state, because
/// deduplicating Raft proposals is this layer's concern and not the metadata
/// store's.
#[derive(Serialize, Deserialize)]
pub(super) struct Snapshot {
    pub(super) state: crate::store::export::ExportedState,
    #[serde(default)]
    pub(super) applied: AppliedIds,
    /// [`MetadataStateMachine::levels_used`]. Left out at 0, which is all a
    /// v0.6.0-preview.7 member can restore: it refuses a snapshot carrying
    /// a non-empty field it does not know.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub(super) levels_used: u16,
    /// Checkpointed shard storage usage rows (level 73), sorted by canonical
    /// shard key. Excluded from `ExportedState` so backups do not carry it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) storage_usage: Vec<crate::store::storage_usage::StorageUsageCheckpoint>,
}

fn is_zero(level: &u16) -> bool {
    *level == 0
}

/// The last released level (v0.6.0-preview.7). Entries at or below it never
/// raise [`MetadataStateMachine::levels_used`], so the mark stays 0, and out
/// of the snapshot, for as long as such a member can still apply the log.
const RELEASED_LEVEL: u16 = 8;

pub struct MetadataStateMachine {
    store: Arc<InMemoryStore>,
    applied: tokio::sync::RwLock<AppliedIds>,
    /// Checkpointed shard storage usage rows applied from
    /// `MetaCommand::CheckpointStorageUsage`, kept ordered for deterministic
    /// Raft snapshots and excluded from backup exports.
    storage_usage: tokio::sync::RwLock<
        BTreeMap<
            crate::store::storage_usage::StorageUsageShardKey,
            crate::store::storage_usage::StorageUsageCheckpoint,
        >,
    >,
    /// The highest level any applied entry needed, counting only levels
    /// above [`RELEASED_LEVEL`]. Derived from the entries alone, so every
    /// replica holds the same mark, and carried in the snapshot.
    levels_used: std::sync::atomic::AtomicU16,
    /// [`AppStateMachine::join_floor`], kept current on apply and restore so
    /// the replication path reads it without touching the store.
    floor: std::sync::atomic::AtomicU16,
    node_reset: std::sync::OnceLock<NodeReset>,
    usage_prune: std::sync::OnceLock<UsagePrune>,
}

/// Called with a node id when that node's record is replaced or removed, and
/// with `None` when the whole state is.
pub(crate) type NodeReset = Box<dyn Fn(Option<&str>) + Send + Sync>;

/// Called when deleted resources or a full import invalidate soft-state
/// storage usage rows.
pub(crate) type UsagePrune =
    Box<dyn Fn(&crate::store::storage_usage::StorageUsagePrune) + Send + Sync>;

impl MetadataStateMachine {
    pub fn new(store: Arc<InMemoryStore>) -> Self {
        // History starts at the first applied level-57 entry, the same index
        // on every member.
        store.without_target_history();
        Self {
            store,
            applied: tokio::sync::RwLock::new(AppliedIds::default()),
            storage_usage: tokio::sync::RwLock::new(BTreeMap::new()),
            levels_used: std::sync::atomic::AtomicU16::new(0),
            floor: std::sync::atomic::AtomicU16::new(0),
            node_reset: std::sync::OnceLock::new(),
            usage_prune: std::sync::OnceLock::new(),
        }
    }

    /// Have `reset` told about node records being replaced, so state kept
    /// beside the log (the leader's heartbeat view) never outlives the
    /// record it describes. Not replicated state: nothing it does may feed
    /// back into apply.
    pub(crate) fn on_node_reset(&self, reset: NodeReset) {
        let _ = self.node_reset.set(reset);
    }

    /// Have `prune` told when a tenant, namespace, stream, cache, or whole
    /// state is deleted or replaced so the leader's soft-state usage table
    /// drops stale rows immediately.
    pub(crate) fn on_storage_usage_prune(&self, prune: UsagePrune) {
        let _ = self.usage_prune.set(prune);
    }

    fn node_reset(&self, node_id: Option<&str>) {
        if let Some(reset) = self.node_reset.get() {
            reset(node_id);
        }
    }

    /// Checkpointed shard storage usage rows in canonical key order.
    pub(crate) async fn storage_usage_checkpoints(
        &self,
    ) -> Vec<crate::store::storage_usage::StorageUsageCheckpoint> {
        self.storage_usage.read().await.values().cloned().collect()
    }

    /// The applied state, for serving reads. Reads need no consensus hop —
    /// the watch contract is pull-based and eventually consistent — which is
    /// the whole reason the state machine is the serving store itself.
    pub fn store(&self) -> &Arc<InMemoryStore> {
        &self.store
    }

    /// The highest level above the last released one that any applied entry
    /// needed, or 0. A member below it refuses something already in the log.
    pub(crate) fn levels_used(&self) -> u16 {
        self.levels_used.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Work the join floor out again from the whole state, after it was
    /// replaced.
    async fn recompute_floor(&self) {
        let floor = self
            .store
            .enabled_fleet_features()
            .await
            .unwrap_or_default()
            .into_iter()
            .map(finalized_level)
            .fold(self.levels_used(), u16::max);
        self.floor.store(floor, std::sync::atomic::Ordering::SeqCst);
    }

    fn raise_floor(&self, level: u16) {
        self.floor
            .fetch_max(level, std::sync::atomic::Ordering::SeqCst);
    }

    /// Apply one already-decoded command. Public for the determinism
    /// harness; the Raft path arrives through [`AppStateMachine::apply`].
    pub async fn dispatch(&self, command: MetaCommand) -> MetaResult {
        crate::store::apply::apply(self.store.as_ref(), self, command).await
    }
}

#[async_trait::async_trait]
impl AppStateMachine for MetadataStateMachine {
    async fn apply(&self, command: &[u8]) -> Vec<u8> {
        // A proposal this state machine has already applied is a retry of a
        // write that succeeded, not a second write. Answering it from the
        // response it produced the first time is what stops a caller being
        // told its own tenant already exists (#529).
        //
        // Read before dispatching, because dispatching is the thing that must
        // not happen twice.
        let rid = crate::store::raft::command::request_id_of(command);
        if let Some(rid) = rid.as_deref()
            && let Some(response) = self.applied.read().await.get(rid)
        {
            metrics::counter!("felix_meta_raft_deduplicated_proposals_total").increment(1);
            return response.clone();
        }

        let result: MetaResult = match decode_command_with_level(command) {
            Ok((command, level)) => {
                // Raised whether or not the command succeeds: a member that
                // cannot decode it diverges either way.
                if level > RELEASED_LEVEL {
                    let before = self
                        .levels_used
                        .fetch_max(level, std::sync::atomic::Ordering::SeqCst);
                    self.raise_floor(level);
                    if before < super::STREAM_FENCE_LEVEL && level >= super::STREAM_FENCE_LEVEL {
                        self.store.start_target_history().await;
                    }
                }
                self.dispatch(command).await
            }
            Err(err) => {
                // Deterministic among members running the same build, but a
                // newer leader applied this for real: in a mixed-version group
                // this member's state now differs from the leader's. The
                // counter is what the rolling-upgrade runbook watches
                // (docs/metadata-raft-design.md, "Upgrading").
                metrics::counter!("felix_meta_raft_unsupported_commands_total").increment(1);
                tracing::error!(
                    error = %err,
                    "committed raft command this build cannot apply; this member's metadata \
                     may now differ from the leader's until it is upgraded and rebuilt"
                );
                Err(err)
            }
        };
        let encoded = encode_result(&result);
        if let Some(rid) = rid {
            self.applied.write().await.insert(rid, encoded.clone());
        }
        encoded
    }

    async fn snapshot(&self) -> Vec<u8> {
        // One lock acquisition, not two: `order` and `responses` are updated
        // together on every insert, so reading them under separate guards
        // could interleave with a concurrent apply and snapshot a `responses`
        // entry with no matching `order` entry (or the reverse).
        let applied = self.applied.read().await.clone();
        let storage_usage = self.storage_usage_checkpoints().await;
        serde_json::to_vec(&Snapshot {
            state: self.store.export_state().await,
            applied,
            levels_used: self.levels_used(),
            storage_usage,
        })
        .expect("exported state serializes by construction")
    }

    async fn restore(&self, snapshot: &[u8]) {
        // Two shapes: this build's, and one from before applied ids were
        // carried. A rolling upgrade installs the older one, and refusing it
        // would make the upgrade the outage.
        let (state, applied, levels_used, storage_usage) =
            match serde_json::from_slice::<Snapshot>(snapshot) {
                Ok(snapshot) => (
                    snapshot.state,
                    snapshot.applied,
                    snapshot.levels_used,
                    snapshot.storage_usage,
                ),
                Err(_) => (
                    serde_json::from_slice(snapshot).expect("snapshot produced by export_state"),
                    AppliedIds::default(),
                    0,
                    Vec::new(),
                ),
            };
        refuse_unknown_fields(snapshot, &state, &applied, levels_used, &storage_usage);
        refuse_renumbered_keys(snapshot, levels_used);
        self.store
            .import_state(state)
            .await
            .expect("snapshot version produced by this cluster");
        *self.applied.write().await = applied;
        {
            let mut map = self.storage_usage.write().await;
            map.clear();
            for row in storage_usage {
                let key = crate::store::storage_usage::StorageUsageShardKey::from_shard_key(
                    &row.key,
                    row.incarnation,
                );
                map.insert(key, row);
            }
        }
        self.levels_used
            .store(levels_used, std::sync::atomic::Ordering::SeqCst);
        // A snapshot from before the level holds no history, and the members
        // that applied the log since recorded none either.
        self.store
            .record_targets(levels_used >= super::STREAM_FENCE_LEVEL)
            .await;
        self.recompute_floor().await;
        self.node_reset(None);
    }

    fn restamp(&self, command: &[u8], now_millis: u64) -> Option<Vec<u8>> {
        crate::store::raft::command::restamp(command, now_millis)
    }

    fn settle_for_level(&self, command: &[u8], level: u16) -> Result<Option<Vec<u8>>, Vec<u8>> {
        crate::store::raft::command::settle_for_level(command, level)
    }

    fn peer_may_propose(&self, command: &[u8], caller: Option<crate::raft::NodeId>) -> bool {
        crate::store::raft::command::peer_may_propose(command, caller)
    }

    fn depends_on_level(&self, command: &[u8]) -> bool {
        crate::store::raft::command::depends_on_level(command)
    }

    fn version(&self) -> u16 {
        crate::store::raft::command::METADATA_VERSION
    }

    /// The higher of the levels the finalized fleet features needed and
    /// [`MetadataStateMachine::levels_used`]: a member below either refuses
    /// entries already in the log or the snapshot.
    fn join_floor(&self) -> u16 {
        self.floor.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// What [`Self::apply`] raises the floor to for `command` when it
    /// succeeds. A command that fails at apply raises nothing, so this
    /// can read high; it never reads low.
    fn floor_of(&self, command: &[u8]) -> u16 {
        floor_of(command)
    }
}

/// The join floor applying `command` raises: its level above
/// [`RELEASED_LEVEL`], or the level a finalized feature needs, including
/// each feature an import brings. An entry this build cannot decode raises
/// nothing here, as in apply.
fn floor_of(command: &[u8]) -> u16 {
    let Ok((command, level)) = decode_command_with_level(command) else {
        return 0;
    };
    let used = if level > RELEASED_LEVEL { level } else { 0 };
    match command {
        MetaCommand::FinalizeFleetFeature { feature, .. } => used.max(finalized_level(feature)),
        MetaCommand::ImportState { state, .. } => state
            .fleet_enabled
            .iter()
            .cloned()
            .map(finalized_level)
            .fold(used, u16::max),
        _ => used,
    }
}

/// The floor a finalized `feature` sets, as apply and
/// [`MetadataStateMachine::recompute_floor`] work it out.
pub(crate) fn finalized_level(feature: String) -> u16 {
    MetaCommand::FinalizeFleetFeature {
        feature,
        hold_unformed: false,
        hold_formed: false,
        keep_counter: false,
    }
    .version()
}

/// Snapshot state fields retired with the hybrid. Accepted on load and
/// ignored: `replica_reports` held the hybrid leaders' reports, which nothing
/// reads now.
const RETIRED_STATE_FIELDS: &[&str] = &["replica_reports"];

/// Panics if the snapshot carries fields this build would drop.
///
/// A snapshot from a newer build (a member rolled back past a level already
/// in use) would otherwise restore without them, silently: a jump-hash
/// stream would come back as modulo. Refusing to start is the loud version.
fn refuse_unknown_fields(
    raw: &[u8],
    state: &crate::store::export::ExportedState,
    applied: &AppliedIds,
    levels_used: u16,
    storage_usage: &[crate::store::storage_usage::StorageUsageCheckpoint],
) {
    let mut original: serde_json::Value = serde_json::from_slice(raw).expect("snapshot is JSON");
    // A retired field is known, not new: an older snapshot may carry it, and
    // it is read as nothing.
    let state_object = match original.get_mut("state") {
        Some(state) => state.as_object_mut(),
        None => original.as_object_mut(),
    };
    if let Some(state_object) = state_object {
        for field in RETIRED_STATE_FIELDS {
            state_object.remove(*field);
        }
    }
    // Compared in whichever of the two shapes it arrived in.
    let decoded = if original.get("state").is_some() {
        let mut decoded = serde_json::json!({ "state": state, "applied": applied });
        if levels_used != 0 {
            decoded["levels_used"] = levels_used.into();
        }
        if !storage_usage.is_empty() {
            decoded["storage_usage"] = serde_json::to_value(storage_usage)
                .expect("storage usage checkpoints serialize by construction");
        }
        decoded
    } else {
        serde_json::to_value(state).expect("exported state serializes by construction")
    };
    let dropped = crate::store::raft::command::fields::dropped_fields(&original, &decoded);
    assert!(
        dropped.is_empty(),
        "snapshot carries fields this build does not know ({}); it was written by a newer \
         release. Run that release on this member instead of this one",
        dropped.join(", ")
    );
}

/// The snapshot fields that hold tenant key state.
const TENANT_KEY_FIELDS: &[&str] = &[
    "tenant_encryption_keys",
    "tenant_keys_seq",
    "tenant_keys_floor",
    "tenant_key_censuses",
    "deleted_tenant_encryption_keys",
];

/// Panics if the snapshot holds tenant key state above the level it records.
///
/// Development builds once numbered the tenant key levels 64 to 67, one below
/// what they are now. A write that makes tenant key state raises the recorded
/// level to at least that state's, so a lower one comes from such a build,
/// and its join floor would be too low here.
fn refuse_renumbered_keys(raw: &[u8], levels_used: u16) {
    const OLD_KEY_LEVELS: std::ops::RangeInclusive<u16> = 64..=67;
    if !OLD_KEY_LEVELS.contains(&levels_used) {
        return;
    }
    let mut value: serde_json::Value = serde_json::from_slice(raw).expect("snapshot is JSON");
    let Some(state) = value
        .get_mut("state")
        .and_then(serde_json::Value::as_object_mut)
    else {
        return;
    };
    state.retain(|field, _| TENANT_KEY_FIELDS.contains(&field.as_str()));
    let needs = crate::store::raft::command::fields::level_of(&serde_json::json!({
        "op": "snapshot",
        "state": state,
    }));
    assert!(
        needs <= levels_used,
        "snapshot holds tenant encryption keys that need metadata level {needs}, but records \
         level {levels_used}: a development build that numbered these levels differently wrote \
         it, and this build cannot use it. Create this cluster's control-plane metadata again"
    );
}

#[cfg(test)]
mod tests;

#[async_trait::async_trait]
impl crate::store::apply::ApplyHooks for MetadataStateMachine {
    fn join_floor(&self) -> u16 {
        crate::raft::AppStateMachine::join_floor(self)
    }
    fn node_reset(&self, node_id: Option<&str>) {
        MetadataStateMachine::node_reset(self, node_id);
    }
    fn raise_floor(&self, level: u16) {
        MetadataStateMachine::raise_floor(self, level);
    }
    async fn recompute_floor(&self) {
        MetadataStateMachine::recompute_floor(self).await;
    }
    async fn checkpoint_storage_usage(
        &self,
        rows: Vec<crate::store::storage_usage::StorageUsageCheckpoint>,
    ) {
        let mut map = self.storage_usage.write().await;
        for row in rows {
            let key = crate::store::storage_usage::StorageUsageShardKey::from_shard_key(
                &row.key,
                row.incarnation,
            );
            let bytes = row
                .bytes
                .max(crate::store::storage_usage::MIN_SHARD_STORAGE_BYTES);
            map.insert(
                key,
                crate::store::storage_usage::StorageUsageCheckpoint { bytes, ..row },
            );
        }
    }
    async fn prune_storage_usage(&self, scope: &crate::store::storage_usage::StorageUsagePrune) {
        self.storage_usage
            .write()
            .await
            .retain(|k, _| !scope.matches(k));
        if let Some(prune) = self.usage_prune.get() {
            prune(scope);
        }
    }
}
