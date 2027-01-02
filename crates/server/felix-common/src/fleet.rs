//! Features that only work once every broker has them.
//!
//! Some behaviour changes what one broker expects of another: how a key maps
//! to a shard, what a peer will check before accepting a write. Turning such a
//! feature on while any serving broker predates it splits the fleet in two.
//! So each broker reports the features it implements when it registers, and
//! the control plane tracks which ones every serving broker supports. Support
//! turns nothing on. An operator finalizes a feature once the whole fleet is
//! upgraded, the control plane answers registrations and heartbeats with the
//! enabled set, and a broker uses a feature only once that answer includes
//! it. Until then any broker may be rolled back. A new cluster has nothing to
//! roll back to, so its control plane finalizes them itself at the first
//! registration.
//!
//! Names on the wire are plain strings. A control plane never needs to know
//! what a feature means to intersect sets of them, and a name it has never
//! seen is kept rather than dropped.
//!
//! Finalizing is one-way: from then on the control plane refuses a broker
//! that lacks the feature, so it is never withdrawn by a late-joining older
//! broker. `docs/control-plane.md` ("Fleet features") has the rules.
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

/// A feature a broker may report, named as it goes on the wire.
///
/// Defined as constants here, one per feature, so every crate that gates on
/// one names it the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FleetFeature(&'static str);

impl FleetFeature {
    /// A feature named `name`. Lowercase `snake_case`, never reused for a
    /// different meaning: a broker that reported the old one would enable
    /// the new.
    pub const fn new(name: &'static str) -> Self {
        Self(name)
    }

    pub const fn name(self) -> &'static str {
        self.0
    }
}

impl std::fmt::Display for FleetFeature {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

/// Streams created once this is enabled map keys to shards with jump
/// consistent hashing. A broker reporting it routes by each stream's recorded
/// mapping, so it can serve a jump-hash stream; the control plane only creates
/// one after every broker can. Existing streams keep the mapping they have.
pub const JUMP_HASH_ROUTING: FleetFeature = FleetFeature::new("jump_hash_routing");

/// Every feature this build implements, which is what a broker reports.
///
/// Add a feature here in the same change that makes the broker honour it,
/// never before: the report is a promise that this build behaves that way.
///
/// A gate that was [seeded](FleetGate::seeded) but not yet adopted reads a
/// feature it was not seeded with as off, though the fleet may have finalized
/// it since. That is safe only while every feature is one of: a prerequisite
/// of [`REPLICA_ELECTION`] (seeded along with it), one whose "off" fails
/// closed (refuses, or keeps a format every broker reads), one checked per
/// shard, or one no broker reads. `every_feature_is_safe_to_read_as_off_before_registration` holds
/// the list, so a new feature has to be placed in it.
pub const IMPLEMENTED: &[FleetFeature] = &[
    GENERATION_START,
    MAJORITY_ACK,
    LEASE_FREE_READS,
    JUMP_HASH_ROUTING,
    ATOMIC_COMMIT,
    PUBLISHER_PRINCIPAL,
    FENCED_CACHES,
    STREAM_INCARNATIONS,
    GROUP_CURSOR_DEPENDENCIES,
    CACHE_INCARNATIONS,
    HEAD_TRIM,
    RAFT_HEAD_TRIM,
    RECORD_HEADERS,
    RAFT_RECORD_HEADERS,
    RAFT_ATOMIC_COMMIT,
    RAFT_STREAM_PURGE,
    RAFT_CONSUMER_GROUPS,
    RAFT_FOLLOWER_READ,
    RAFT_WRITTEN_COMMIT,
    RAFT_CONDITIONAL_BATCHES,
    RAFT_ALONE_REFORM,
    RAFT_ABANDON,
    RAFT_MEMORY_SHARDS,
    RAFT_SNAPSHOT_OFFSETS,
    RAFT_REFORM_OFFSETS,
    RAFT_BATCH_ENTRIES,
    RAFT_CACHE_BATCH_ENTRIES,
    ENCRYPTED_STORAGE,
    STORAGE_REFUSALS,
    STORAGE_QUOTAS,
];

/// What every 0.8 broker reports and uses from the start: every feature in
/// [`IMPLEMENTED`] except these, which wait for the fleet:
///
/// - [`PUBLISHER_PRINCIPAL`] is an opt-in rather than a version.
/// - [`RAFT_WRITTEN_COMMIT`] relaxes durability, so it is on from the start
///   only in a new cluster: one restored from a backup, or whose brokers
///   served before, keeps fsyncing on every Raft commit until an operator
///   finalizes it.
/// - [`RAFT_BATCH_ENTRIES`] is safe only once the control plane plans
///   re-forms in offsets, so a broker waits for the control plane's word: it
///   finalizes the feature after [`RAFT_REFORM_OFFSETS`], once every
///   control-plane member is at metadata level 63.
/// - [`RAFT_CACHE_BATCH_ENTRIES`] waits for [`RAFT_BATCH_ENTRIES`].
///
/// A feature added since 0.8, such as [`ENCRYPTED_STORAGE`], is also left
/// out, and goes in [`IMPLEMENTED`] only. There is no upgrade from 0.7, so no
/// member of a 0.8 fleet can lack a baseline feature: the control plane
/// refuses a broker that does not report them all, and a broker's
/// [`FleetGate`] has them on before any registration.
pub const BASELINE: &[FleetFeature] = &[
    GENERATION_START,
    MAJORITY_ACK,
    LEASE_FREE_READS,
    JUMP_HASH_ROUTING,
    ATOMIC_COMMIT,
    FENCED_CACHES,
    STREAM_INCARNATIONS,
    GROUP_CURSOR_DEPENDENCIES,
    CACHE_INCARNATIONS,
    HEAD_TRIM,
    RAFT_HEAD_TRIM,
    RECORD_HEADERS,
    RAFT_RECORD_HEADERS,
    RAFT_ATOMIC_COMMIT,
    RAFT_STREAM_PURGE,
    RAFT_CONSUMER_GROUPS,
    RAFT_FOLLOWER_READ,
    RAFT_CONDITIONAL_BATCHES,
    RAFT_ALONE_REFORM,
    RAFT_ABANDON,
    RAFT_MEMORY_SHARDS,
    RAFT_SNAPSHOT_OFFSETS,
    RAFT_REFORM_OFFSETS,
];

/// The [`BASELINE`] features `offered` lacks, in order. Empty for any 0.8
/// broker.
pub fn below_baseline(offered: &BTreeSet<String>) -> Vec<&'static str> {
    BASELINE
        .iter()
        .map(|feature| feature.name())
        .filter(|name| !offered.contains(*name))
        .collect()
}

/// A leader writes a generation-start record whenever it starts leading a
/// stream shard at a new generation, and its quorum mark counts only records
/// of its own generation. The record needs storage format v4, which an older
/// build refuses, so it waits for the whole fleet. See
/// `docs/replication-design.md` ("The generation-start record").
pub const GENERATION_START: FleetFeature = FleetFeature::new("generation_start");

/// A `Quorum` stream shard acknowledges a write once a majority of its
/// replicas has answered that it holds it at the leader's generation, with
/// neither the control-plane report nor the lease on the write's path. Safe
/// only when every broker fences a majority before it serves a promoted
/// shard, so a broker running with `FELIX_INTERNAL_FENCE=false` does not
/// report it. Takes effect alongside [`GENERATION_START`]. See
/// `docs/replication-design.md` ("Acknowledging by the followers").
pub const MAJORITY_ACK: FleetFeature = FleetFeature::new("majority_ack");

/// A `Quorum` read confirms that this broker still leads the shard with one
/// round of fences at its own generation, answered by a majority after the
/// read began, instead of trusting the lease. Like [`MAJORITY_ACK`] it rests
/// on every broker fencing before it serves a promoted shard, so a broker
/// running with `FELIX_INTERNAL_FENCE=false` does not report it. Takes effect
/// alongside [`MAJORITY_ACK`] and [`GENERATION_START`]. See
/// `docs/replication-design.md` ("Reads without the lease").
pub const LEASE_FREE_READS: FleetFeature = FleetFeature::new("lease_free_reads");

/// [`MAJORITY_ACK`] for `Quorum` caches: a write or counter add is
/// acknowledged once a majority of the cache shard's replicas has answered
/// that it holds it at the leader's generation, and a promoted cache shard
/// never opens on the lease. Safe only when every broker fences a promoted
/// cache shard's cache and counter logs before it serves, which a build
/// without this feature does not, so a broker running with
/// `FELIX_INTERNAL_FENCE=false` does not report it. Takes effect alongside
/// [`MAJORITY_ACK`] and [`GENERATION_START`]. See
/// `docs/replication-design.md` ("Acknowledging by the followers").
pub const FENCED_CACHES: FleetFeature = FleetFeature::new("fenced_caches");

/// A stream shard accepts atomic commits: an event and state updates written
/// as one commit record. The record needs a replication
/// mark an older build refuses, so it waits for the whole fleet. See
/// `docs/atomic-commit.md`.
pub const ATOMIC_COMMIT: FleetFeature = FleetFeature::new("atomic_commit");

/// A durable stream stores the principal that published each record, and
/// replication ships it. The record carries a mark an
/// older build refuses, so it waits for the whole fleet. See
/// `docs/protocol.md` ("Publisher").
pub const PUBLISHER_PRINCIPAL: FleetFeature = FleetFeature::new("publisher_principal");

/// Streams created once this is enabled carry an incarnation, and a broker
/// keeps each incarnation's logs in directories of their own, so a stream
/// deleted and created again under the same name starts empty. A broker that
/// predates it would keep a new stream's records in the directory the deleted
/// one used, so the control plane gives incarnations only once every broker
/// reports it. See `docs/durable-storage.md` ("Deleting a stream").
pub const STREAM_INCARNATIONS: FleetFeature = FleetFeature::new("stream_incarnations");

/// Has no effect from 0.8 on: nothing reads it. The name stays because older
/// brokers still report and finalize it. In 0.7 it gated a cursor layout that
/// recorded the dead-letter log a group needed ("Consumer-group cursor
/// values" in `docs/storage-format.md`).
pub const GROUP_CURSOR_DEPENDENCIES: FleetFeature = FleetFeature::new("group_cursor_dependencies");

/// Caches created once this is enabled carry an incarnation, kept in cache
/// and counter directories of their own, so a cache deleted and created
/// again under the same name starts empty. Separate from
/// [`STREAM_INCARNATIONS`] because a broker that has that one but predates
/// this would open an incarnated cache's records in the deleted cache's
/// directories. See `docs/durable-storage.md` ("Deleting a cache").
pub const CACHE_INCARNATIONS: FleetFeature = FleetFeature::new("cache_incarnations");

/// A durable stream shard accepts head trims: a trim record that hides the
/// records below its floor, shipped with a replication mark an older build
/// refuses. So it waits for the whole fleet.
/// See `docs/durable-storage.md` ("Conditional head trim").
pub const HEAD_TRIM: FleetFeature = FleetFeature::new("head_trim");

/// A stream shard on the Raft engine accepts head trims: the trim is a Raft
/// entry of its own kind, which a build that predates this refuses, holding
/// replication to it at that entry. So it waits for the whole fleet, and for
/// [`HEAD_TRIM`]. See `docs/per-shard-raft.md` ("Head trims").
pub const RAFT_HEAD_TRIM: FleetFeature = FleetFeature::new("raft_head_trim");

/// A follower of a stream shard on the Raft engine serves a read that could
/// start below a head trim's floor once it has applied the leader's read
/// index, asked with a Raft message a build that predates this does not
/// know. Until the fleet finalizes it such a read goes to the leader. See
/// `docs/per-shard-raft.md` ("Head trims").
pub const RAFT_FOLLOWER_READ: FleetFeature = FleetFeature::new("raft_follower_read");

/// A durable stream stores each record's headers and key, and replication and
/// forwarding carry them. An older build refuses a record with them, so a cluster accepts headers only once the
/// whole fleet has finalized this. A lone broker has no fleet and accepts
/// them from the start. See `docs/protocol.md` ("Extended frames and record
/// headers").
pub const RECORD_HEADERS: FleetFeature = FleetFeature::new("record_headers");

/// A stream shard on the Raft engine stores each record's publisher and its
/// headers and key: such a record is a Raft entry of its own kind, which a
/// build that predates this refuses, holding replication to it at that
/// entry. So it waits for the whole fleet, and for [`RECORD_HEADERS`]. See
/// `docs/per-shard-raft.md` ("Publishers and record headers").
pub const RAFT_RECORD_HEADERS: FleetFeature = FleetFeature::new("raft_record_headers");

/// A stream shard on the Raft engine accepts atomic commits: a commit record
/// is a Raft entry of its own kind, which a build that predates this refuses,
/// holding replication to it at that entry. So it waits for the whole fleet,
/// and for [`ATOMIC_COMMIT`]. See `docs/per-shard-raft.md` ("Atomic commits").
pub const RAFT_ATOMIC_COMMIT: FleetFeature = FleetFeature::new("raft_atomic_commit");

/// A stream shard on the Raft engine serves consumer groups: each group
/// write is a Raft entry of its own kind, which a build that predates this
/// refuses, holding replication to it at that entry. So it waits for the
/// whole fleet. Until it is finalized a group operation on a Raft shard is
/// refused. See `docs/per-shard-raft.md` ("Consumer groups").
pub const RAFT_CONSUMER_GROUPS: FleetFeature = FleetFeature::new("raft_consumer_groups");

/// A stream shard on the Raft engine takes conditional publishes of several
/// records, each batch one entry. The batch entry itself waits on
/// [`RAFT_BATCH_ENTRIES`]; this feature is in [`BASELINE`], so every 0.8
/// broker has it on from the start and it gates nothing more. The name stays
/// because brokers report it by name on the wire. See `docs/per-shard-raft.md`
/// ("Conditional publishes").
pub const RAFT_CONDITIONAL_BATCHES: FleetFeature = FleetFeature::new("raft_conditional_batches");

/// The Raft engine serves in-memory stream shards: each runs as a memory
/// group the engine opens, admits through and fans out from. A broker does
/// this whether or not the fleet finalized the feature, since it has no other
/// path to serve them on. It still reports the name, so a fleet that
/// finalized it admits the broker. See `docs/memory-groups-design.md`.
pub const RAFT_MEMORY_SHARDS: FleetFeature = FleetFeature::new("raft_memory_shards");

/// A stream snapshot on the Raft engine carries the offset after its last
/// entry, so a member that installs it resumes there and not one past the
/// entry's index. The layout that carries it is one a build that predates
/// this refuses, so it waits for the whole fleet. Until then a snapshot
/// keeps the older layout, which is right while an entry takes one offset.
/// See `docs/per-shard-raft.md` ("Purging below the floor").
pub const RAFT_SNAPSHOT_OFFSETS: FleetFeature = FleetFeature::new("raft_snapshot_offsets");

/// A broker holding the only copy of a replication factor 1 Raft group
/// re-forms it itself after a machine crash that rotated its storage id,
/// asking the control plane to record the next epoch in one checked command
/// (`StartAloneEpoch`, metadata level 55) that a build before it refuses.
/// So it waits for the whole fleet. Until it is finalized such a group stays
/// not ready, as before. See `docs/per-shard-raft.md` ("A standalone broker
/// re-forms itself").
pub const RAFT_ALONE_REFORM: FleetFeature = FleetFeature::new("raft_alone_reform");

/// A stream shard on the Raft engine frees the disk below its head trim: a
/// member writes a stream snapshot at a point below its floor and purges its
/// log up to it, and a member behind the purge installs that snapshot. A
/// build that predates this refuses every stream snapshot, so a purge would
/// leave it stuck behind the leader. So it waits for the whole fleet, and
/// for [`RAFT_HEAD_TRIM`]. See `docs/per-shard-raft.md` ("Purging below the
/// floor").
pub const RAFT_STREAM_PURGE: FleetFeature = FleetFeature::new("raft_stream_purge");

/// Every change of a shard's replica set, and the next generation a leader
/// opens for a replacement, is fenced jointly: a majority of the set being
/// left and of the one replacing it must take the fence before the new set
/// serves. A prerequisite of [`REPLICA_ELECTION`], finalized first so no shard
/// elects while another still changes sets without it. A broker reports it
/// when it offers `ELECTION`. See
/// `docs/replication-design.md` ("Electing without the control plane").
pub const JOINT_FENCE: FleetFeature = FleetFeature::new("joint_fence");

/// Replicas elect a leader themselves when the leader is lost, without the
/// control plane, which adopts the result. Needs every broker to offer the
/// `ELECTION` peer capability and check replica sets, and the control plane
/// to keep the pending set and adoption. A broker reports it when it offers
/// `ELECTION`. Cache shards elect only once
/// [`FENCED_CACHES`] is finalized; otherwise they stay on the lease. See
/// `docs/replication-design.md` ("Electing without the control plane").
pub const REPLICA_ELECTION: FleetFeature = FleetFeature::new("replica_election");

/// Not a feature: how a broker reports that it offers the `ELECTION` peer
/// capability, which the control plane cannot see on the peer wire. It rides
/// in the reported set so registration needs no new field. Kept out of
/// [`IMPLEMENTED`] and added to a broker's report in the change that makes it
/// offer `ELECTION`, so every build reports it false until then. The control
/// plane finalizes [`JOINT_FENCE`] and [`REPLICA_ELECTION`] only when every
/// serving broker reports it.
pub const PEER_ELECTION: FleetFeature = FleetFeature::new("peer_election");

/// Not a feature: how a broker reports that its shard leaders name, in each
/// replica report, the followers holding the generation's start record. The
/// control plane re-admits a replaced copy only on that word, so it finalizes
/// [`JOINT_FENCE`] only when every serving broker reports this. Kept out of
/// [`IMPLEMENTED`], like [`PEER_ELECTION`]; every broker from this build on
/// adds it to its report.
pub const START_HOLDERS: FleetFeature = FleetFeature::new("start_holders");

/// Not a feature: how a broker reports that it fences every change of leader
/// it is named to, a move's cut-over and a failover to the move's destination
/// included, not only a promotion. Placement promotes a fenced move's
/// destination only on this word: a broker without it would take that
/// promotion as the cut-over it expected and serve without the fence. Kept
/// out of [`IMPLEMENTED`], like [`PEER_ELECTION`], and reported only with the
/// fence on.
pub const FENCES_EVERY_CHANGE: FleetFeature = FleetFeature::new("fences_every_change");

/// What a broker offering the `ELECTION` peer capability adds to its report:
/// that it offers it, that it fences set changes jointly once [`JOINT_FENCE`]
/// is finalized, and that it stands for election once [`REPLICA_ELECTION`]
/// is.
pub const ELECTION_REPORTED: &[FleetFeature] = &[PEER_ELECTION, JOINT_FENCE, REPLICA_ELECTION];
/// Not a feature: how a broker reports that, under [`JOINT_FENCE`], it marks
/// a wiped copy of its own a learner and its leaders leave a learner's
/// answers out of their marks. A build that does not would let a wiped copy
/// vote and count, so the control plane finalizes [`JOINT_FENCE`] only when
/// every serving broker reports this. Kept out of [`IMPLEMENTED`], like
/// [`PEER_ELECTION`].
pub const NON_VOTING: FleetFeature = FleetFeature::new("non_voting");

/// Every broker can run a stream shard on the Raft engine and take part in
/// its switch from the hybrid: the seal, and a member start from the seal's
/// base. The control plane orders a seal only once this is finalized. No
/// build reports it yet, so no shard that holds data can switch
/// (`docs/per-shard-raft.md`, "Moving a shard from the hybrid to Raft").
pub const SHARD_RAFT: FleetFeature = FleetFeature::new("shard_raft");

/// A Raft shard on a `periodic` or `none` broker commits on a written
/// majority: its log tells openraft an append is flushed once it is written
/// and the copy's `raft-reserved` covers it, so the log fsyncs on the
/// broker's own schedule instead of on every commit. Every copy counts only
/// below a synced reservation, and a rotation carries it, so a later epoch
/// can start above every index a lost tail gave out. A fleet that finalized
/// it must not downgrade below the build that carries the reservation
/// (`docs/per-shard-raft.md`, "Proposal: commit on a written majority").
pub const RAFT_WRITTEN_COMMIT: FleetFeature = FleetFeature::new("raft_written_commit");

/// Every broker starts a blank copy of an abandoned Raft group's epoch at
/// the epoch's first index, never from index 0. The control plane writes an
/// abandon only once this is finalized (`docs/per-shard-raft.md`,
/// "Abandoning a lost group").
pub const RAFT_ABANDON: FleetFeature = FleetFeature::new("raft_abandon");

/// Every broker starts a re-formed Raft epoch at the first offset its
/// `raft-epoch` base records, not at one derived from the first index, and
/// its re-form survey reports each copy's reserved next offset. Baseline, so
/// the control plane refuses a broker without it, but finalizing needs
/// metadata level 61, where the control plane keeps a base's first offset.
/// Until it is finalized a re-form plan starts the epoch's offsets at its
/// first index, which an older broker derives by itself
/// (`docs/raft-batch-entries-design.md`, "The fleet gate for offset bounds").
pub const RAFT_REFORM_OFFSETS: FleetFeature = FleetFeature::new("raft_reform_offsets");

/// A Raft stream shard's leader proposes a publish of several records as one
/// entry, so it commits or is cut whole and an idempotent producer's batch
/// is checked as one. Such an entry is a Raft entry kind a build that
/// predates this refuses, holding replication to it at that entry, and once
/// it is in a log an offset can be far above its entry's index. So it waits
/// for the whole fleet and for [`RAFT_SNAPSHOT_OFFSETS`] and
/// [`RAFT_REFORM_OFFSETS`]: snapshots and re-forms must already work in
/// offsets. Until it is finalized a plain publish of several records is an
/// entry per record, and a conditional or idempotent one of several is
/// refused with nothing written. Every build that reports it applies such entries, whatever its
/// fleet has finalized (`docs/raft-batch-entries-design.md`).
pub const RAFT_BATCH_ENTRIES: FleetFeature = FleetFeature::new("raft_batch_entries");

/// A Raft cache shard's leader puts the writes that queue while it appends
/// into one entry. The entry is the batch kind [`RAFT_BATCH_ENTRIES`] adds,
/// but with cache writes inside, which a build that has only that feature
/// refuses, so it waits for the whole fleet and for [`RAFT_BATCH_ENTRIES`].
/// A cache snapshot whose log holds such an entry is written in a layout a
/// build before it refuses. Until it is finalized each cache write is an
/// entry of its own. Every build that reports it applies packed entries,
/// whatever its fleet has finalized (`docs/raft-batch-entries-design.md`).
pub const RAFT_CACHE_BATCH_ENTRIES: FleetFeature = FleetFeature::new("raft_cache_batch_entries");

/// A broker holding tenant keys seals the shards of a tenant with a key:
/// each gets a `keyring`, and its new segments are version 10, which a
/// build that predates this takes for damage. So a broker makes no new
/// keyring until the whole fleet has finalized this. A new cluster does at
/// its first registration; an upgraded one waits for its operator, so the
/// upgrade can be rolled back until then. A shard that
/// already has a keyring opens under it either way, and a data directory
/// that holds a sealed segment refuses a fleet without this. A lone broker
/// seals from the start. See `docs/encryption-at-rest-design.md`.
pub const ENCRYPTED_STORAGE: FleetFeature = FleetFeature::new("encrypted_storage");

/// An owner answers a forwarded write it refuses for a storage quota or a low
/// disk with a code of its own, internal codes 16 and 17. A peer that predates
/// them cannot decode one, so the owner answers `Unavailable` until the whole
/// fleet has finalized this: true, since nothing was written, but the
/// forwarder sends the write again until its budget runs out. The refusals
/// themselves need no feature. A new cluster finalizes it at its first
/// registration; an upgraded one waits for its operator. A lone broker
/// forwards nothing. See `docs/internal-protocol.md`.
pub const STORAGE_REFUSALS: FleetFeature = FleetFeature::new("storage_refusals");

/// Every broker enforces tenant and namespace storage limits and reports
/// storage usage. A limit cannot be set on the control plane until this
/// feature is finalized. Needs [`STORAGE_REFUSALS`] (typed refusal wire codes)
/// and [`RAFT_SNAPSHOT_OFFSETS`] (offset-rule marker so trimmed shards can
/// free space). See `docs/tenant-storage-quotas-design.md`.
pub const STORAGE_QUOTAS: FleetFeature = FleetFeature::new("storage_quotas");

/// Not a feature: how a broker reports that it keeps a tenant key version
/// the control plane retired until a census of its own, started after it
/// saw the retire, finds nothing under it. The control plane retires a
/// version only while every node not declared dead reports this. Kept out
/// of [`IMPLEMENTED`], like [`PEER_ELECTION`]
/// (`docs/tenant-key-retirement-design.md`).
pub const TENANT_KEY_RETIRE: FleetFeature = FleetFeature::new("tenant_key_retire");

/// Not a feature: how a broker reports that it was started with an encryption
/// root key, so it can hold tenant keys. The control plane places a shard of a
/// tenant with a key only on nodes that report this, since any other refuses
/// to open it. It follows the broker's settings, not its build, so it is never
/// finalized. Kept out of [`IMPLEMENTED`], like [`PEER_ELECTION`]
/// (`docs/encryption-at-rest-design.md`).
pub const ENCRYPTION_ROOT_KEY: FleetFeature = FleetFeature::new("encryption_root_key");

/// The most features one gate tracks. A report longer than this is cut, which
/// only ever leaves features off.
pub const MAX_FEATURES: usize = 64;

/// The features every one of `reports` includes: what a fleet supports. No
/// reports at all means none.
pub fn minimum<'a, I>(reports: I) -> BTreeSet<String>
where
    I: IntoIterator<Item = &'a BTreeSet<String>>,
{
    let mut reports = reports.into_iter();
    let Some(first) = reports.next() else {
        return BTreeSet::new();
    };
    let mut common = first.clone();
    for report in reports {
        common.retain(|name| report.contains(name));
        if common.is_empty() {
            break;
        }
    }
    common
}

/// The features in `required` that `offered` lacks, in order.
pub fn missing<'a>(required: &'a BTreeSet<String>, offered: &BTreeSet<String>) -> Vec<&'a str> {
    required
        .iter()
        .filter(|name| !offered.contains(*name))
        .map(String::as_str)
        .collect()
}

/// The features a broker uses `feature` only alongside, in the order they
/// can be finalized. The control plane refuses to finalize `feature` before
/// them: on its own it turns nothing on at the brokers, while the control
/// plane, reading the enabled set, would act as if it had. Empty for a
/// feature that needs no other, or a name this build does not know.
pub fn prerequisites(feature: &str) -> &'static [FleetFeature] {
    const BY_FOLLOWERS: &[FleetFeature] = &[GENERATION_START, MAJORITY_ACK];
    // A replaced copy stops being a learner only once it holds its
    // generation's start record, which leaders write under generation_start.
    // A joint fence opens a new stream or cache only on knowing its shard
    // came first, which a broker tells only from an incarnation above 0.
    const FOR_JOINT_FENCE: &[FleetFeature] =
        &[GENERATION_START, STREAM_INCARNATIONS, CACHE_INCARNATIONS];
    const FOR_ELECTION: &[FleetFeature] = &[
        GENERATION_START,
        MAJORITY_ACK,
        LEASE_FREE_READS,
        STREAM_INCARNATIONS,
        CACHE_INCARNATIONS,
        JOINT_FENCE,
    ];
    if feature == REPLICA_ELECTION.name() {
        FOR_ELECTION
    } else if feature == JOINT_FENCE.name() {
        FOR_JOINT_FENCE
    } else if feature == MAJORITY_ACK.name() {
        &[GENERATION_START]
    } else if feature == RAFT_HEAD_TRIM.name() {
        &[HEAD_TRIM]
    } else if feature == RAFT_STREAM_PURGE.name() {
        &[HEAD_TRIM, RAFT_HEAD_TRIM]
    } else if feature == RAFT_RECORD_HEADERS.name() {
        &[RECORD_HEADERS]
    } else if feature == RAFT_ATOMIC_COMMIT.name() {
        &[ATOMIC_COMMIT]
    } else if feature == RAFT_BATCH_ENTRIES.name() {
        &[RAFT_SNAPSHOT_OFFSETS, RAFT_REFORM_OFFSETS]
    } else if feature == RAFT_CACHE_BATCH_ENTRIES.name() {
        &[
            RAFT_SNAPSHOT_OFFSETS,
            RAFT_REFORM_OFFSETS,
            RAFT_BATCH_ENTRIES,
        ]
    } else if feature == STORAGE_QUOTAS.name() {
        &[STORAGE_REFUSALS, RAFT_SNAPSHOT_OFFSETS]
    } else if feature == SHARD_RAFT.name() {
        &[GENERATION_START]
    } else if feature == LEASE_FREE_READS.name() || feature == FENCED_CACHES.name() {
        BY_FOLLOWERS
    } else {
        &[]
    }
}

/// One broker's view of which features the fleet has enabled.
///
/// Built from what this broker reported, so it can only ever enable a
/// feature this broker has. Checking it is one atomic load and a scan of a
/// few names, cheap enough for a per-message path.
///
/// Features only turn on. The control plane never disables a finalized
/// feature, so an answer missing one is stale (an instance whose copy lags)
/// and is ignored rather than switching routing back and forth. A broker that registers again starts a
/// new gate from what that registration answers.
#[derive(Debug)]
pub struct FleetGate {
    reported: Box<[String]>,
    /// The bits of the [`BASELINE`] features this broker reported: on from
    /// the start and never turned off.
    baseline: u64,
    enabled: AtomicU64,
    /// A registration's answer has been taken. Until then `enabled` is
    /// empty because nothing was asked, not because nothing is enabled.
    adopted: AtomicBool,
}

/// [`FleetGate`] read once, so several decisions agree on one answer.
#[derive(Debug, Clone, Copy)]
pub struct FleetView<'a> {
    reported: &'a [String],
    enabled: u64,
    adopted: bool,
}

impl FleetView<'_> {
    /// [`FleetGate::supports`] as of this view.
    pub fn supports(&self, feature: FleetFeature) -> bool {
        self.reported
            .iter()
            .position(|reported| reported == feature.name())
            .is_some_and(|bit| self.enabled & (1 << bit) != 0)
    }

    /// Whether this broker reported `feature`, so the fleet could ever
    /// enable it here.
    pub fn reports(&self, feature: FleetFeature) -> bool {
        self.reported
            .iter()
            .any(|reported| reported == feature.name())
    }

    /// Whether this process had taken a registration's answer when the view
    /// was read. Before that, a feature missing from the view may be enabled.
    pub fn adopted(&self) -> bool {
        self.adopted
    }

    /// Whether `feature` is enabled, or `None` when this view cannot say: it
    /// is off here but no registration has answered, so the fleet may have
    /// finalized it since. An enabled feature is always known, as finalizing
    /// is one-way, and so is one this broker does not report, which the
    /// fleet never enables here.
    pub fn decides(&self, feature: FleetFeature) -> Option<bool> {
        if self.supports(feature) {
            Some(true)
        } else if !self.reports(feature) {
            Some(false)
        } else {
            self.adopted.then_some(false)
        }
    }
}

impl FleetGate {
    /// A gate for a broker reporting `reported`, with only its [`BASELINE`]
    /// features enabled.
    pub fn new<I, S>(reported: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let reported: BTreeSet<String> = reported.into_iter().map(Into::into).collect();
        let reported: Box<[String]> = reported.into_iter().take(MAX_FEATURES).collect();
        let baseline = reported
            .iter()
            .enumerate()
            .filter(|(_, name)| BASELINE.iter().any(|feature| feature.name() == *name))
            .fold(0, |bits, (bit, _)| bits | (1 << bit));
        Self {
            reported,
            baseline,
            enabled: AtomicU64::new(baseline),
            adopted: AtomicBool::new(false),
        }
    }

    /// A gate for a broker reporting `reported` that starts with `persisted`
    /// enabled: features an earlier registration of this broker answered
    /// with. It is not adopted, so a feature missing from `persisted` stays
    /// undecided ([`FleetView::decides`]) until a registration answers and
    /// [`Self::restart`] replaces the set. A persisted name this broker does
    /// not report is left off.
    pub fn seeded<I, S, P>(reported: I, persisted: P) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
        P: IntoIterator,
        P::Item: AsRef<str>,
    {
        let gate = Self::new(reported);
        let bits = persisted
            .into_iter()
            .filter_map(|name| gate.bit(name.as_ref()))
            .fold(0, |bits, bit| bits | (1 << bit));
        gate.enabled.store(bits | gate.baseline, Ordering::Release);
        gate
    }

    /// A gate for exactly what this build implements.
    pub fn for_this_build() -> Self {
        Self::new(IMPLEMENTED.iter().map(|feature| feature.name()))
    }

    /// What this broker reports to the control plane.
    pub fn reported(&self) -> BTreeSet<String> {
        self.reported.iter().cloned().collect()
    }

    /// Whether an operator has enabled `feature` for the fleet, as far as
    /// this broker has been told. Every broker supporting it is not enough.
    pub fn supports(&self, feature: FleetFeature) -> bool {
        self.supports_name(feature.name())
    }

    /// The enabled set and whether it came from a registration, read once.
    pub fn view(&self) -> FleetView<'_> {
        // `adopted` first: set after the swap, so seeing it means seeing at
        // least the registration's answer.
        let adopted = self.adopted.load(Ordering::Acquire);
        FleetView {
            reported: &self.reported,
            enabled: self.enabled.load(Ordering::Acquire),
            adopted,
        }
    }

    /// [`Self::supports`] by wire name.
    pub fn supports_name(&self, name: &str) -> bool {
        let enabled = self.enabled.load(Ordering::Acquire);
        self.reported
            .iter()
            .position(|reported| reported == name)
            .is_some_and(|bit| enabled & (1 << bit) != 0)
    }

    /// The features enabled so far.
    pub fn enabled(&self) -> Vec<&str> {
        self.names(self.enabled.load(Ordering::Acquire))
    }

    /// Take the enabled set from a heartbeat. Returns the features this
    /// turned on; a feature missing from `fleet` stays as it was.
    pub fn observe<'a, I>(&self, fleet: I) -> Vec<&str>
    where
        I: IntoIterator<Item = &'a str>,
    {
        let bits = self.bits(fleet);
        let before = self.enabled.fetch_or(bits, Ordering::AcqRel);
        self.names(bits & !before)
    }

    /// Start over from a registration's answer, which is exact where a
    /// heartbeat's may lag. Returns the features this turned off, which is
    /// empty unless the control plane lost its state.
    pub fn restart<'a, I>(&self, fleet: I) -> Vec<&str>
    where
        I: IntoIterator<Item = &'a str>,
    {
        let bits = self.bits(fleet) | self.baseline;
        let before = self.enabled.swap(bits, Ordering::AcqRel);
        self.adopted.store(true, Ordering::Release);
        self.names(before & !bits)
    }

    fn bits<'a, I>(&self, fleet: I) -> u64
    where
        I: IntoIterator<Item = &'a str>,
    {
        fleet
            .into_iter()
            .filter_map(|name| self.bit(name))
            .fold(0, |bits, bit| bits | (1 << bit))
    }

    fn bit(&self, name: &str) -> Option<usize> {
        self.reported.iter().position(|reported| reported == name)
    }

    fn names(&self, bits: u64) -> Vec<&str> {
        self.reported
            .iter()
            .enumerate()
            .filter(|(bit, _)| bits & (1 << bit) != 0)
            .map(|(_, name)| name.as_str())
            .collect()
    }
}

#[cfg(test)]
mod tests;
