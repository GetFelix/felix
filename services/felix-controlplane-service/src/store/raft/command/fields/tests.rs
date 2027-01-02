//! Keeps `fields.txt` in step with the replicated types.
//!
//! The samples below are written as full struct literals, never with
//! `..Default::default()`, so a new field does not compile until it has a
//! value here. Give every optional field a non-default value and key every
//! map by `"*"`, so that the field shows up in the serialized shape. The
//! shape is then compared with the table, and a path the table does not list
//! fails the test until it is given a level.
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::*;
use crate::auth::felix_token::{SigningKey, TenantSigningKeys};
use crate::auth::idp_registry::{ClaimMappings, IdpIssuerConfig};
use crate::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use crate::auth::refresh_token::{Narrowing, RefreshToken};
use crate::model::RaftGroupRecord;
use crate::model::{
    Cache, CacheChange, CacheChangeOp, CacheKey, CachePatchRequest, ConsistencyLevel,
    DeliveryGuarantee, MoveReason, Namespace, NamespaceChange, NamespaceChangeOp, NamespaceKey,
    Node, NodeCapacity, NodeChange, NodeChangeOp, NodeLifecycle, NodePatchRequest, NodeSpec,
    NodeStatus, RetentionPolicy, ShardAssignment, ShardAssignmentChange, ShardAssignmentChangeOp,
    ShardKey, ShardKind, ShardState, Stream, StreamChange, StreamChangeOp, StreamKey, StreamKind,
    StreamPatchRequest, StreamRouting, Tenant, TenantChange, TenantChangeOp,
};
use crate::store::export::{ExportedLog, ExportedState};
use crate::store::raft::command::{HeartbeatSeen, METADATA_VERSION, MetaCommand, NodeIncarnation};
use crate::store::raft::state_machine::{AppliedIds, Snapshot};
use crate::store::{AuthChange, Revocation, TenantAuthSeed};

fn s(value: &str) -> String {
    value.to_string()
}

fn any_map<V>(value: V) -> BTreeMap<String, V> {
    BTreeMap::from([(s(ANY_KEY), value)])
}

fn tenant() -> Tenant {
    Tenant {
        tenant_id: s("t"),
        display_name: s("T"),
    }
}

fn namespace_key() -> NamespaceKey {
    NamespaceKey {
        tenant_id: s("t"),
        namespace: s("n"),
    }
}

fn namespace() -> Namespace {
    Namespace {
        tenant_id: s("t"),
        namespace: s("n"),
        display_name: s("N"),
    }
}

fn stream_key() -> StreamKey {
    StreamKey {
        tenant_id: s("t"),
        namespace: s("n"),
        stream: s("s"),
    }
}

fn retention() -> RetentionPolicy {
    RetentionPolicy {
        max_age_seconds: Some(1),
        max_size_bytes: Some(1),
    }
}

fn stream() -> Stream {
    Stream {
        tenant_id: s("t"),
        namespace: s("n"),
        stream: s("s"),
        kind: StreamKind::Stream,
        shards: 2,
        replication_factor: 3,
        retention: retention(),
        consistency: ConsistencyLevel::Quorum,
        delivery: DeliveryGuarantee::AtLeastOnce,
        durable: true,
        region: Some(s("r")),
        routing: StreamRouting::JumpHash,
        incarnation: 7,
        mount: Some(s("m/")),
    }
}

fn stream_patch() -> StreamPatchRequest {
    StreamPatchRequest {
        retention: Some(retention()),
        consistency: Some(ConsistencyLevel::Leader),
        delivery: Some(DeliveryGuarantee::AtMostOnce),
        durable: Some(true),
        mount: Some(Some(s("m/"))),
    }
}

fn cache_key() -> CacheKey {
    CacheKey {
        tenant_id: s("t"),
        namespace: s("n"),
        cache: s("c"),
    }
}

fn cache() -> Cache {
    Cache {
        tenant_id: s("t"),
        namespace: s("n"),
        cache: s("c"),
        display_name: s("C"),
        shards: 2,
        replication_factor: 3,
        consistency: ConsistencyLevel::Quorum,
        incarnation: 7,
    }
}

fn capacity() -> NodeCapacity {
    NodeCapacity {
        max_shards: Some(1),
        weight: 2,
    }
}

fn node() -> Node {
    Node {
        node_id: s("b"),
        spec: NodeSpec {
            advertise_addr: s("a:1"),
            client_addr: Some(s("a:2")),
            kafka_addr: Some(s("a:3")),
            region: s("r"),
            zone: Some(s("z")),
            labels: any_map(s("v")),
            capacity: capacity(),
        },
        status: NodeStatus {
            lifecycle: NodeLifecycle::Live,
            last_heartbeat_at_millis: 1,
            registered_at_millis: 1,
            incarnation: 1,
            features: BTreeSet::from([s("f")]),
            storage_id: Some(s("0123456789abcdef0123456789abcdef")),
        },
    }
}

fn node_patch() -> NodePatchRequest {
    NodePatchRequest {
        region: Some(s("r")),
        labels: Some(any_map(s("v"))),
        capacity: Some(capacity()),
        lifecycle: Some(NodeLifecycle::Draining),
        internal: Some(true),
    }
}

fn shard_key() -> ShardKey {
    ShardKey {
        tenant_id: s("t"),
        namespace: s("n"),
        stream: s("s"),
        shard: 1,
        kind: ShardKind::Cache,
    }
}

fn assignment() -> ShardAssignment {
    ShardAssignment {
        key: shard_key(),
        leader: s("b"),
        replicas: vec![s("c")],
        generation: 1,
        state: ShardState::Draining,
        successor: Some(s("c")),
        joining: Some(s("c")),
        move_started_at_millis: Some(1),
        move_reason: Some(MoveReason::Drain),
        incarnation: 7,
        fence_storage_ids: any_map(s("0123456789abcdef0123456789abcdef")),
        member_storage_ids: any_map(s("0123456789abcdef0123456789abcdef")),
        learners: BTreeSet::from([s("c")]),
        pending_set: Some(crate::model::PendingSet {
            replicas: vec![s("d")],
            generation: 1,
        }),
        previous_generation: Some(1),
        readmitted: vec![crate::model::Readmitted {
            node: s("c"),
            storage_id: s("0123456789abcdef0123456789abcdef"),
            generation: 1,
            offset: 1,
        }],
        placed: Some(crate::model::PlacedInEpoch {
            epoch: 1,
            brokers: BTreeSet::from([s("b")]),
        }),
        switch: Some(crate::model::ShardSwitch {
            generation: 1,
            sealer: s("b"),
            sealer_copy: Some(s("0123456789abcdef0123456789abcdef")),
            report: Some(seal_report()),
        }),
        raft: RaftGroupRecord::default()
            .with_copy_ids(any_map(1))
            .with_target_counter(4)
            .with_target(Some(crate::model::RaftTarget {
                counter: 1,
                members: any_map(1),
            }))
            .with_floor(Some(crate::model::RaftFloor {
                incarnation: 1,
                offset_floor: 1,
                epoch: 1,
                index: 1,
                term: 1,
                next_offset: Some(1),
            }))
            .with_formed(Some(crate::model::RaftFormed {
                incarnation: 1,
                epoch: 1,
            }))
            .with_voters(Some(crate::model::RaftVoters {
                incarnation: 1,
                epoch: 1,
                index: 1,
                members: any_map(1),
            }))
            .with_ordered(Some(crate::model::RaftOrdered {
                incarnation: 1,
                epoch: 1,
                targets: vec![crate::model::RaftTarget {
                    counter: 1,
                    members: any_map(1),
                }],
                lost: true,
            }))
            .with_seed(Some(crate::model::RaftSeed {
                incarnation: 1,
                epoch: 1,
                members: any_map(1),
                starts: any_map(wire_start()),
            }))
            .with_bases(Some(crate::model::RaftBases {
                incarnation: 1,
                bases: vec![crate::model::RaftEpochBase {
                    base_last: Some(crate::model::RaftLogId {
                        index: 1,
                        epoch: 1,
                        term: 1,
                    }),
                    first_index: 1,
                    first_offset: Some(1),
                    lost_end: Some(1),
                }],
            }))
            .with_leader(Some(crate::model::RaftLeader {
                incarnation: 1,
                epoch: 1,
                term: 1,
                node: s("leader"),
            })),
    }
}

fn wire_start() -> felix_storage::raft_copy::WireStart {
    felix_storage::raft_copy::WireStart {
        voter: Some(1),
        kept: Some(s("kept")),
        floor: Some(felix_storage::raft_copy::WireFloor {
            offset: 1,
            floor: 1,
            headers: vec![1],
        }),
        needs_accept_loss: true,
        accepted: true,
    }
}

fn seal_report() -> crate::model::SealReport {
    let side = crate::model::SealedSideLog {
        start: 1,
        end: 2,
        digest: "ab".repeat(32),
    };
    crate::model::SealReport {
        generation: 1,
        offset: 2,
        start: 1,
        digest: "ab".repeat(32),
        dead_letters: side.clone(),
        cursors: side,
        voters: any_map(s("0123456789abcdef0123456789abcdef")),
    }
}

fn jwks() -> jsonwebtoken::jwk::JwkSet {
    serde_json::from_value(serde_json::json!({"keys": [
        {"kty": "EC", "kid": "e", "alg": "ES256", "use": "sig", "crv": "P-256", "x": "AA", "y": "AA"},
        {"kty": "RSA", "kid": "r", "alg": "RS256", "use": "sig", "n": "AA", "e": "AQ"},
    ]}))
    .expect("sample jwks")
}

fn issuer() -> IdpIssuerConfig {
    IdpIssuerConfig {
        issuer: s("https://idp"),
        audiences: vec![s("a")],
        discovery_url: Some(s("https://idp/d")),
        jwks_url: Some(s("https://idp/j")),
        jwks: Some(jwks()),
        single_use_jti: true,
        max_token_lifetime_seconds: Some(120),
        refresh_ttl_seconds: Some(300),
        claim_mappings: ClaimMappings {
            subject_claim: s("sub"),
            groups_claim: Some(s("groups")),
        },
    }
}

fn policy() -> PolicyRule {
    PolicyRule {
        subject: s("role:r"),
        object: s("tenant:t"),
        action: s("stream.read"),
    }
}

fn grouping() -> GroupingRule {
    GroupingRule {
        user: s("u"),
        role: s("role:r"),
    }
}

fn signing_key() -> SigningKey {
    SigningKey {
        kid: s("k"),
        alg: jsonwebtoken::Algorithm::EdDSA,
        private_key: [1; 32],
        public_key: [1; 32],
    }
}

fn signing_keys() -> TenantSigningKeys {
    TenantSigningKeys {
        current: signing_key(),
        previous: vec![signing_key()],
    }
}

fn encryption_keys() -> crate::model::TenantEncryptionKeys {
    crate::model::TenantEncryptionKeys {
        current: s("k"),
        keys: vec![encryption_key()],
        retired: vec![crate::model::RetiredEncryptionKey {
            kid: s("r"),
            created_at_secs: 1,
            retired_at_secs: 2,
        }],
    }
}

fn encryption_key() -> crate::model::TenantEncryptionKey {
    crate::model::TenantEncryptionKey {
        kid: s("k"),
        sealed: s("b"),
        created_at_secs: 1,
        superseded_seq: 1,
    }
}

fn key_census() -> crate::model::TenantKeyCensus {
    crate::model::TenantKeyCensus {
        incarnation: 1,
        registered_at_millis: 1,
        storage_id: Some(s("d")),
        keys_seq: 1,
        complete: true,
        older: vec![crate::model::CensusVersion {
            kid: s("k"),
            keyrings: 1,
            offloaded: 1,
        }],
        unsure_tenants: vec![s("t")],
        behind: vec![crate::model::BehindTenant {
            tenant: s("t"),
            seq: 1,
        }],
    }
}

fn refresh_token() -> RefreshToken {
    RefreshToken {
        token_id: s("i"),
        tenant_id: s("t"),
        principal_id: s("p"),
        groups: vec![s("g")],
        secret_hash: s("h"),
        family_id: s("f"),
        issued_at_secs: 1,
        expires_at_secs: 1,
        used: true,
        revoked: true,
        narrowing: Some(Narrowing {
            requested: Some(vec![s("stream.read")]),
            resources: Some(vec![s("stream:t/n/s")]),
            permissions: Some(vec![s("stream.publish:stream:t/n/s")]),
            audience: s("felix-broker"),
            may_act: Some(s("p:g")),
        }),
        rotated: Some(crate::auth::refresh_token::Rotation {
            at_secs: 1,
            successor_id: s("n"),
        }),
        chain_expires_at_secs: Some(2),
    }
}

fn root_sequence() -> crate::model::RootSequence {
    crate::model::RootSequence {
        storage_id: s("0123456789abcdef0123456789abcdef"),
        sequence: 1,
        incarnation: 1,
    }
}

fn placement_ack() -> crate::model::PlacementAck {
    crate::model::PlacementAck {
        incarnation: 1,
        node_incarnation: 1,
    }
}

fn log<T>(item: T) -> ExportedLog<T> {
    ExportedLog {
        next_seq: 1,
        items: vec![item],
    }
}

/// An audit entry with every optional field set.
fn audit_entry() -> crate::audit::AuditEntry {
    crate::audit::AuditEntry {
        at_ms: 1,
        member: s("1"),
        listener: s("api"),
        peer: Some(s("127.0.0.1:1")),
        method: s("POST"),
        route: s("/v1/tenants/{tenant_id}"),
        path: s("/v1/tenants/t"),
        tenant: Some(s("t")),
        subject: Some(s("p")),
        actor: Some(s("g")),
        cert_sha256: Some(s("00")),
        credential: s("felix_token"),
        status: 403,
        refusal: Some(s("forbidden")),
        suppressed: 1,
    }
}

fn exported() -> ExportedState {
    let mut audit = crate::audit::AuditLog::default();
    audit.append(vec![audit_entry()]);
    ExportedState {
        audit,
        deleted_stream_names: vec![stream_key()],
        deleted_cache_names: vec![cache_key()],
        issued_targets: vec![crate::model::IssuedTargets {
            key: shard_key(),
            incarnation: 2,
            sets: vec![[s("a"), s("b")].into()],
        }],
        stream_fences: vec![crate::model::StreamDeleteFence {
            kind: ShardKind::Stream,
            tenant_id: s("t"),
            namespace: s("n"),
            stream: s("s"),
            incarnation: 2,
            shards: vec![crate::model::FencedShard {
                shard: 0,
                voter_sets: vec![[s("a"), s("b")].into()],
            }],
            stopped: [s("a")].into(),
        }],
        cluster_identity: Some(crate::store::identity::ClusterIdentity {
            group_id: s("g"),
            shard_engine: s("hybrid"),
            adopts_existing: true,
        }),
        unplaced: [shard_key().owner(1)].into(),
        root_sequences: vec![(s("b"), root_sequence())],
        placement_incarnation: 1,
        placement_acks: vec![(s("b"), placement_ack())],
        tenant_keys_seq: 1,
        tenant_keys_floor: 1,
        tenant_key_censuses: vec![(s("b"), key_census())],
        v: 1,
        tenants: vec![(s("t"), tenant())],
        namespaces: vec![(namespace_key(), namespace())],
        streams: vec![(stream_key(), stream())],
        caches: vec![(cache_key(), cache())],
        nodes: vec![(s("b"), node())],
        node_changes: log(NodeChange {
            seq: 1,
            op: NodeChangeOp::Registered,
            node_id: s("b"),
            node: Some(node()),
        }),
        shards: vec![(shard_key(), assignment())],
        shard_changes: log(ShardAssignmentChange {
            seq: 1,
            op: ShardAssignmentChangeOp::Assigned,
            key: shard_key(),
            assignment: Some(assignment()),
        }),
        tenant_changes: log(TenantChange {
            seq: 1,
            op: TenantChangeOp::Created,
            tenant_id: s("t"),
            tenant: Some(tenant()),
        }),
        namespace_changes: log(NamespaceChange {
            seq: 1,
            op: NamespaceChangeOp::Created,
            key: namespace_key(),
            namespace: Some(namespace()),
        }),
        stream_changes: log(StreamChange {
            seq: 1,
            op: StreamChangeOp::Created,
            key: stream_key(),
            stream: Some(stream()),
            deleted_through: Some(1),
        }),
        cache_changes: log(CacheChange {
            seq: 1,
            op: CacheChangeOp::Created,
            key: cache_key(),
            cache: Some(cache()),
            deleted_through: Some(1),
        }),
        idp_issuers: vec![(s("t"), vec![issuer()])],
        tenant_signing_keys: vec![(s("t"), signing_keys())],
        rbac_policies: vec![(s("t"), vec![policy()])],
        rbac_groupings: vec![(s("t"), vec![grouping()])],
        auth_bootstrapped: vec![(s("t"), true)],
        moves_paused: true,
        placement_token: 1,
        placement_holder: Some(s("h")),
        refresh_tokens: vec![refresh_token()],
        fleet_enabled: BTreeSet::from([s("f")]),
        declared_dead: vec![crate::model::DeclaredDead {
            node_id: s("b"),
            storage_id: s("s"),
        }],
        principal_revocations: vec![crate::auth::revocation::PrincipalRevocation {
            seq: 1,
            tenant_id: s("t"),
            principal_id: s("p"),
            revoked_at: 1,
            assertions_revoked_at: Some(1),
        }],
        used_jtis: crate::auth::jti::UsedJtiState {
            horizon: 1,
            records: vec![crate::auth::jti::UsedJti {
                issuer: s("i"),
                jti: s("j"),
                until: 1,
            }],
        },
        tenant_encryption_keys: vec![(s("t"), encryption_keys())],
        stream_tombstones: vec![crate::model::StreamTombstone {
            tenant_id: s("t"),
            namespace: s("n"),
            stream: s("s"),
            incarnation: 1,
        }],
        cache_tombstones: vec![crate::model::CacheTombstone {
            tenant_id: s("t"),
            namespace: s("n"),
            cache: s("c"),
            incarnation: 1,
        }],
        deleted_tenant_encryption_keys: vec![(s("t"), vec![s("k")])],
        default_storage_limit: Some(1_048_576),
        tenant_storage_limits: vec![(
            s("t"),
            crate::model::TenantStorageLimit::Bytes { bytes: 2_097_152 },
        )],
        namespace_storage_limits: vec![(namespace_key(), 1_048_576)],
    }
}

fn snapshot() -> Snapshot {
    Snapshot {
        state: exported(),
        applied: AppliedIds {
            order: VecDeque::from([s("r")]),
            responses: any_map(vec![1]),
        },
        levels_used: 10,
        storage_usage: vec![crate::store::storage_usage::StorageUsageCheckpoint {
            key: shard_key(),
            incarnation: 1,
            term: 1,
            bytes: crate::store::storage_usage::MIN_SHARD_STORAGE_BYTES,
        }],
    }
}

/// One of every variant. The match in `op_of` stops a new variant from
/// compiling until it has an arm; give it a sample here too.
fn commands() -> Vec<MetaCommand> {
    vec![
        MetaCommand::CreateTenant { tenant: tenant() },
        MetaCommand::DeleteTenant {
            names: true,
            unassign: true,
            tenant_id: s("t"),
            take_shards: true,
            incarnations: true,
            fence: true,
            fence_memory: true,
            retire_keys: true,
        },
        MetaCommand::CreateNamespace {
            namespace: namespace(),
        },
        MetaCommand::DeleteNamespace {
            names: true,
            unassign: true,
            key: namespace_key(),
            take_shards: true,
            incarnations: true,
            fence: true,
            fence_memory: true,
        },
        MetaCommand::CreateStream {
            needs_identity: true,
            names: true,
            stream: stream(),
            incarnations: true,
        },
        MetaCommand::PatchStream {
            key: stream_key(),
            patch: stream_patch(),
            fence: true,
        },
        MetaCommand::DeleteStream {
            names: true,
            unassign: true,
            key: stream_key(),
            take_reports: true,
            incarnations: true,
            fence: true,
            fence_memory: true,
        },
        MetaCommand::CreateCache {
            needs_identity: true,
            names: true,
            cache: cache(),
            incarnations: true,
        },
        MetaCommand::PatchCache {
            key: cache_key(),
            patch: CachePatchRequest {
                display_name: Some(s("C")),
            },
        },
        MetaCommand::DeleteCache {
            names: true,
            fence: true,
            unassign: true,
            key: cache_key(),
            take_reports: true,
            incarnations: true,
        },
        MetaCommand::RegisterNode { node: node() },
        MetaCommand::PatchNode {
            node_id: s("b"),
            patch: node_patch(),
        },
        MetaCommand::DeleteNode {
            node_id: s("b"),
            forget_reports: true,
            needs_dead: true,
        },
        MetaCommand::RecordNodeHeartbeat {
            node_id: s("b"),
            incarnation: 1,
            at_millis: 1,
        },
        MetaCommand::ExpireStaleNodes {
            expiry_before_millis: 1,
        },
        MetaCommand::SetNodeLifecycle {
            node_id: s("b"),
            lifecycle: NodeLifecycle::Draining,
        },
        MetaCommand::PutShardAssignment {
            seq_generation: true,
            assignment: assignment(),
            start_placed: true,
            hold_unformed: true,
            keep_counter: true,
            joint_top_up: true,
        },
        MetaCommand::PutShardAssignmentIf {
            seq_generation: true,
            assignment: assignment(),
            expected_generation: Some(1),
        },
        MetaCommand::PutShardAssignmentFenced {
            seq_generation: true,
            assignment: assignment(),
            expected_generation: Some(1),
            fence: 1,
            at_least: 3,
            record_previous: true,
            start_placed: true,
            hold_unformed: true,
            keep_counter: true,
            joint_top_up: true,
        },
        MetaCommand::TakePlacementLease { holder: s("h") },
        MetaCommand::DeleteShardAssignment { key: shard_key() },
        MetaCommand::SetMovesPaused { paused: true },
        MetaCommand::RecordClusterIdentity {
            group_id: s("g"),
            shard_engine: s("hybrid"),
        },
        MetaCommand::RecordRootSequence {
            node_id: s("b"),
            heard: root_sequence(),
        },
        MetaCommand::RecordPlacementAck {
            node_id: s("b"),
            heard: placement_ack(),
        },
        MetaCommand::RecordRaftCopyId {
            key: shard_key(),
            node_id: s("b"),
            node_registered_at_millis: 1,
            node_incarnation: 1,
            copy_id: 1,
            keep_ordered: true,
            shard_incarnation: Some(1),
            hold_target: true,
            group_epoch: Some(1),
            keep_seed: true,
            if_unreported: true,
            joint_top_up: true,
        },
        MetaCommand::DeclareNodeDead {
            node_id: s("b"),
            unstored: true,
        },
        MetaCommand::RecordAudit {
            entries: vec![audit_entry()],
        },
        MetaCommand::StartReformedEpoch {
            key: shard_key(),
            start: crate::model::ReformEpochStart {
                incarnation: 1,
                expected_epoch: 1,
                planned_floor: Some(1),
                base: crate::model::RaftEpochBase {
                    base_last: Some(crate::model::RaftLogId {
                        index: 1,
                        epoch: 1,
                        term: 1,
                    }),
                    first_index: 2,
                    first_offset: Some(1),
                    lost_end: Some(1),
                },
                voters: any_map(1),
                dead: BTreeSet::from([s("b")]),
                starts: any_map(wire_start()),
            },
            settle_target: true,
        },
        MetaCommand::StartAloneEpoch {
            key: shard_key(),
            node_id: s("b"),
            start: crate::model::ReformEpochStart {
                incarnation: 1,
                expected_epoch: 1,
                planned_floor: Some(1),
                base: crate::model::RaftEpochBase {
                    base_last: Some(crate::model::RaftLogId {
                        index: 1,
                        epoch: 1,
                        term: 1,
                    }),
                    first_index: 2,
                    first_offset: Some(1),
                    lost_end: Some(1),
                },
                voters: any_map(1),
                dead: BTreeSet::from([s("b")]),
                starts: any_map(wire_start()),
            },
            settle_target: true,
        },
        MetaCommand::RecordStreamStopped {
            node_id: s("b"),
            kind: ShardKind::Cache,
            key: stream_key(),
            incarnation: 2,
        },
        MetaCommand::AbandonRaftEpoch {
            key: shard_key(),
            start: crate::model::AbandonEpochStart {
                incarnation: 1,
                expected_epoch: 1,
                expected_generation: 1,
                leader: s("b"),
                planned_at_millis: 1,
                offset_gap: 1,
                offsets: false,
            },
        },
        MetaCommand::RecordRaftFloors {
            node_id: s("b"),
            floors: vec![crate::model::RaftFloorReport {
                key: shard_key(),
                incarnation: 1,
                epoch: 1,
                index: 1,
                term: 1,
                voters: Some(any_map(1)),
                next_offset: Some(1),
            }],
            mark_formed: true,
            vouched_voters: true,
            note_leader: true,
            native_floor: true,
        },
        MetaCommand::SealShard {
            key: shard_key(),
            expected_generation: 1,
        },
        MetaCommand::AcceptSealReport {
            key: shard_key(),
            report: seal_report(),
            sealer: s("b"),
            keep_ordered: true,
        },
        MetaCommand::GiveUpSeal {
            key: shard_key(),
            generation: 1,
            sealer: s("b"),
        },
        MetaCommand::UpsertIdpIssuer {
            tenant_id: s("t"),
            issuer: issuer(),
        },
        MetaCommand::DeleteIdpIssuer {
            tenant_id: s("t"),
            issuer: s("https://idp"),
        },
        MetaCommand::AddRbacPolicy {
            tenant_id: s("t"),
            policy: policy(),
        },
        MetaCommand::AddRbacGrouping {
            tenant_id: s("t"),
            grouping: grouping(),
        },
        MetaCommand::SetTenantSigningKeys {
            tenant_id: s("t"),
            keys: signing_keys(),
        },
        MetaCommand::RemoveRbacPolicy {
            tenant_id: s("t"),
            policy: policy(),
        },
        MetaCommand::RemoveRbacGrouping {
            tenant_id: s("t"),
            grouping: grouping(),
        },
        MetaCommand::StageSigningKey {
            tenant_id: s("t"),
            key: signing_key(),
        },
        MetaCommand::ActivateSigningKey {
            tenant_id: s("t"),
            kid: s("k"),
        },
        MetaCommand::RetireSigningKey {
            tenant_id: s("t"),
            kid: s("k"),
        },
        MetaCommand::EnsureSigningKeys {
            tenant_id: s("t"),
            candidate: signing_keys(),
        },
        MetaCommand::SetTenantAuthBootstrapped {
            tenant_id: s("t"),
            bootstrapped: true,
        },
        MetaCommand::SeedRbac {
            tenant_id: s("t"),
            policies: vec![policy()],
            groupings: vec![grouping()],
        },
        MetaCommand::BootstrapTenantAuth {
            tenant_id: s("t"),
            seed: TenantAuthSeed {
                issuers: vec![issuer()],
                policies: vec![policy()],
                groupings: vec![grouping()],
                signing_keys: signing_keys(),
            },
        },
        MetaCommand::ImportState {
            state: Box::new(exported()),
            overwrite: true,
            mark_unplaced: true,
            raise_incarnation: true,
            lose_ordered: true,
            fence_keys: true,
        },
        MetaCommand::InsertRefreshToken {
            token: refresh_token(),
        },
        MetaCommand::TakeRefreshToken {
            tenant_id: s("t"),
            token_id: s("i"),
            now_secs: 1,
        },
        MetaCommand::RevokeRefreshFamily {
            tenant_id: s("t"),
            family_id: s("f"),
        },
        MetaCommand::RevokeRefreshTokensForPrincipal {
            tenant_id: s("t"),
            principal_id: s("p"),
        },
        MetaCommand::PurgeExpiredRefreshTokens { before_secs: 1 },
        MetaCommand::ExpireNodes {
            nodes: vec![NodeIncarnation {
                node_id: s("b"),
                incarnation: 1,
            }],
        },
        MetaCommand::CheckpointHeartbeats {
            beats: vec![HeartbeatSeen {
                node_id: s("b"),
                incarnation: 1,
                at_millis: 1,
            }],
        },
        MetaCommand::CheckpointStorageUsage {
            rows: vec![crate::store::storage_usage::StorageUsageCheckpoint {
                key: shard_key(),
                incarnation: 1,
                term: 1,
                bytes: crate::store::storage_usage::MIN_SHARD_STORAGE_BYTES,
            }],
        },
        MetaCommand::SetDefaultStorageLimit {
            bytes: Some(1_048_576),
        },
        MetaCommand::SetTenantStorageLimit {
            tenant_id: s("t"),
            limit: Some(crate::model::TenantStorageLimit::Bytes { bytes: 2_097_152 }),
        },
        MetaCommand::SetNamespaceStorageLimit {
            tenant_id: s("t"),
            namespace: s("n"),
            bytes: Some(1_048_576),
        },
        MetaCommand::RegisterNodeInFleet {
            node: node(),
            replaced_storage_id: Some(s("d")),
            dead_by_storage: true,
        },
        MetaCommand::FinalizeFleetFeature {
            feature: s("f"),
            hold_unformed: true,
            hold_formed: true,
            keep_counter: true,
        },
        MetaCommand::CreateResources {
            needs_identity: true,
            names: true,
            streams: vec![stream()],
            caches: vec![cache()],
            incarnations: true,
        },
        MetaCommand::RevokePrincipals {
            tenant_id: s("t"),
            principal_ids: vec![s("p")],
            revoked_at: 1,
            assertions: true,
        },
        MetaCommand::ChangeAuthAndRevoke {
            tenant_id: s("t"),
            change: AuthChange::RemovePolicy(policy()),
            revocation: Revocation {
                principal_ids: vec![s("p")],
                revoked_at: 1,
            },
        },
        MetaCommand::ChangeAuthAndRevoke {
            tenant_id: s("t"),
            change: AuthChange::RemoveGrouping(grouping()),
            revocation: Revocation {
                principal_ids: vec![s("p")],
                revoked_at: 1,
            },
        },
        MetaCommand::ChangeAuthAndRevoke {
            tenant_id: s("t"),
            change: AuthChange::UpsertIssuer(issuer()),
            revocation: Revocation {
                principal_ids: vec![s("p")],
                revoked_at: 1,
            },
        },
        MetaCommand::ChangeAuthAndRevoke {
            tenant_id: s("t"),
            change: AuthChange::DeleteIssuer(s("i")),
            revocation: Revocation {
                principal_ids: vec![s("p")],
                revoked_at: 1,
            },
        },
        MetaCommand::RotateRefreshToken {
            tenant_id: s("t"),
            token_id: s("i"),
            now_secs: 1,
            next: refresh_token(),
        },
        MetaCommand::ClaimJti {
            issuer: s("i"),
            jti: s("j"),
            until: 1,
            now_secs: 1,
        },
        MetaCommand::AddTenantEncryptionKey {
            tenant_id: s("t"),
            key: encryption_key(),
            count: true,
        },
        MetaCommand::ResealTenantEncryptionKey {
            tenant_id: s("t"),
            kid: s("k"),
            sealed: s("b"),
        },
        MetaCommand::StartTenantKeyCounter {},
        MetaCommand::RecordTenantKeyCensus {
            node_id: s("b"),
            census: key_census(),
        },
        MetaCommand::RetireTenantEncryptionKey {
            tenant_id: s("t"),
            kid: s("k"),
            at_secs: 1,
        },
    ]
}

fn op_of(command: &MetaCommand) -> &'static str {
    match command {
        MetaCommand::CreateTenant { .. } => "create_tenant",
        MetaCommand::DeleteTenant { .. } => "delete_tenant",
        MetaCommand::CreateNamespace { .. } => "create_namespace",
        MetaCommand::DeleteNamespace { .. } => "delete_namespace",
        MetaCommand::CreateStream { .. } => "create_stream",
        MetaCommand::PatchStream { .. } => "patch_stream",
        MetaCommand::DeleteStream { .. } => "delete_stream",
        MetaCommand::CreateCache { .. } => "create_cache",
        MetaCommand::PatchCache { .. } => "patch_cache",
        MetaCommand::DeleteCache { .. } => "delete_cache",
        MetaCommand::RegisterNode { .. } => "register_node",
        MetaCommand::PatchNode { .. } => "patch_node",
        MetaCommand::DeleteNode { .. } => "delete_node",
        MetaCommand::RecordNodeHeartbeat { .. } => "record_node_heartbeat",
        MetaCommand::ExpireStaleNodes { .. } => "expire_stale_nodes",
        MetaCommand::SetNodeLifecycle { .. } => "set_node_lifecycle",
        MetaCommand::PutShardAssignment { .. } => "put_shard_assignment",
        MetaCommand::PutShardAssignmentIf { .. } => "put_shard_assignment_if",
        MetaCommand::PutShardAssignmentFenced { .. } => "put_shard_assignment_fenced",
        MetaCommand::TakePlacementLease { .. } => "take_placement_lease",
        MetaCommand::DeleteShardAssignment { .. } => "delete_shard_assignment",
        MetaCommand::SetMovesPaused { .. } => "set_moves_paused",
        MetaCommand::RecordClusterIdentity { .. } => "record_cluster_identity",
        MetaCommand::RecordRootSequence { .. } => "record_root_sequence",
        MetaCommand::RecordPlacementAck { .. } => "record_placement_ack",
        MetaCommand::RecordRaftCopyId { .. } => "record_raft_copy_id",
        MetaCommand::RecordRaftFloors { .. } => "record_raft_floors",
        MetaCommand::DeclareNodeDead { .. } => "declare_node_dead",
        MetaCommand::RecordAudit { .. } => "record_audit",
        MetaCommand::StartReformedEpoch { .. } => "start_reformed_epoch",
        MetaCommand::StartAloneEpoch { .. } => "start_alone_epoch",
        MetaCommand::AbandonRaftEpoch { .. } => "abandon_raft_epoch",
        MetaCommand::RecordStreamStopped { .. } => "record_stream_stopped",
        MetaCommand::SealShard { .. } => "seal_shard",
        MetaCommand::AcceptSealReport { .. } => "accept_seal_report",
        MetaCommand::GiveUpSeal { .. } => "give_up_seal",
        MetaCommand::UpsertIdpIssuer { .. } => "upsert_idp_issuer",
        MetaCommand::DeleteIdpIssuer { .. } => "delete_idp_issuer",
        MetaCommand::AddRbacPolicy { .. } => "add_rbac_policy",
        MetaCommand::AddRbacGrouping { .. } => "add_rbac_grouping",
        MetaCommand::SetTenantSigningKeys { .. } => "set_tenant_signing_keys",
        MetaCommand::RemoveRbacPolicy { .. } => "remove_rbac_policy",
        MetaCommand::RemoveRbacGrouping { .. } => "remove_rbac_grouping",
        MetaCommand::StageSigningKey { .. } => "stage_signing_key",
        MetaCommand::ActivateSigningKey { .. } => "activate_signing_key",
        MetaCommand::RetireSigningKey { .. } => "retire_signing_key",
        MetaCommand::EnsureSigningKeys { .. } => "ensure_signing_keys",
        MetaCommand::SetTenantAuthBootstrapped { .. } => "set_tenant_auth_bootstrapped",
        MetaCommand::SeedRbac { .. } => "seed_rbac",
        MetaCommand::BootstrapTenantAuth { .. } => "bootstrap_tenant_auth",
        MetaCommand::ImportState { .. } => "import_state",
        MetaCommand::InsertRefreshToken { .. } => "insert_refresh_token",
        MetaCommand::TakeRefreshToken { .. } => "take_refresh_token",
        MetaCommand::RevokeRefreshFamily { .. } => "revoke_refresh_family",
        MetaCommand::RevokeRefreshTokensForPrincipal { .. } => {
            "revoke_refresh_tokens_for_principal"
        }
        MetaCommand::PurgeExpiredRefreshTokens { .. } => "purge_expired_refresh_tokens",
        MetaCommand::ExpireNodes { .. } => "expire_nodes",
        MetaCommand::CheckpointHeartbeats { .. } => "checkpoint_heartbeats",
        MetaCommand::CheckpointStorageUsage { .. } => "checkpoint_storage_usage",
        MetaCommand::SetDefaultStorageLimit { .. } => "set_default_storage_limit",
        MetaCommand::SetTenantStorageLimit { .. } => "set_tenant_storage_limit",
        MetaCommand::SetNamespaceStorageLimit { .. } => "set_namespace_storage_limit",
        MetaCommand::RegisterNodeInFleet { .. } => "register_node_in_fleet",
        MetaCommand::FinalizeFleetFeature { .. } => "finalize_fleet_feature",
        MetaCommand::CreateResources { .. } => "create_resources",
        MetaCommand::RevokePrincipals { .. } => "revoke_principals",
        MetaCommand::ChangeAuthAndRevoke { .. } => "change_auth_and_revoke",
        MetaCommand::RotateRefreshToken { .. } => "rotate_refresh_token",
        MetaCommand::ClaimJti { .. } => "claim_jti",
        MetaCommand::AddTenantEncryptionKey { .. } => "add_tenant_encryption_key",
        MetaCommand::ResealTenantEncryptionKey { .. } => "reseal_tenant_encryption_key",
        MetaCommand::StartTenantKeyCounter { .. } => "start_tenant_key_counter",
        MetaCommand::RecordTenantKeyCensus { .. } => "record_tenant_key_census",
        MetaCommand::RetireTenantEncryptionKey { .. } => "retire_tenant_encryption_key",
    }
}

/// Every path the samples serialize, rooted at the op for a command and at
/// `snapshot` for the snapshot. The op itself is a path too, carrying the
/// variant's level.
fn shape() -> BTreeSet<String> {
    let mut paths = BTreeSet::new();
    for command in commands() {
        let value = serde_json::to_value(&command).expect("serializes");
        let op = value["op"].as_str().expect("op").to_string();
        assert_eq!(op, op_of(&command));
        paths.insert(op.clone());
        for (key, child) in value.as_object().expect("object") {
            if key == "op" {
                continue;
            }
            let mut path = format!("{op}.{key}");
            paths.insert(path.clone());
            walk(child, &mut path, &|_| false, &mut |p, _| {
                paths.insert(p.to_string());
            });
        }
    }
    let value = serde_json::to_value(snapshot()).expect("serializes");
    walk(&value, &mut s("snapshot"), &|_| false, &mut |p, _| {
        paths.insert(p.to_string());
    });
    paths
}

#[test]
fn the_table_lists_every_replicated_field() {
    let table = parse(TABLE);
    let shape = shape();
    let missing: Vec<_> = shape
        .iter()
        .filter(|path| !table.contains_key(path.as_str()))
        .map(|path| format!("{METADATA_VERSION} {path}"))
        .collect();
    let stale: Vec<_> = table
        .keys()
        .filter(|path| !shape.contains(**path))
        .collect();
    assert!(
        missing.is_empty(),
        "replicated fields missing from fields.txt. An older member drops a \
         field it does not know, so each new one needs a new metadata version: \
         raise METADATA_VERSION and add these at that level (a field the \
         proposer must never drop also needs a fallback or a refusal below it):\n{}",
        missing.join("\n")
    );
    assert!(
        stale.is_empty(),
        "fields.txt lists paths no replicated type has: {stale:?}"
    );
}

#[test]
fn no_level_is_newer_than_this_build() {
    for (path, level) in parse(TABLE) {
        assert!(
            level <= METADATA_VERSION,
            "{path} is at level {level}, above METADATA_VERSION {METADATA_VERSION}"
        );
    }
}

#[test]
fn each_variant_is_listed_at_its_level() {
    let table = parse(TABLE);
    for command in commands() {
        let op = op_of(&command);
        assert_eq!(
            table.get(op).copied(),
            Some(command.variant_level()),
            "{op} is listed at a different level than MetaCommand::variant_level gives"
        );
    }
}

/// Each sample needs the level of the newest field it itself carries (an op
/// with several samples, like the auth changes, carries different parts in
/// each), and the sample that carries the newest field in the whole table
/// for its op must reach that level.
#[test]
fn a_command_needs_the_level_of_its_newest_field() {
    let table = parse(TABLE);
    for command in commands() {
        let op = op_of(&command);
        let value = serde_json::to_value(&command).expect("serializes");
        let mut own = BTreeSet::from([s(op)]);
        for (key, child) in value.as_object().expect("object") {
            if key == "op" {
                continue;
            }
            let mut path = format!("{op}.{key}");
            own.insert(path.clone());
            walk(child, &mut path, &|_| false, &mut |p, _| {
                own.insert(p.to_string());
            });
        }
        let newest = own
            .iter()
            .map(|path| table[path.as_str()])
            .max()
            .unwrap_or(0);
        assert_eq!(command.version(), newest, "{op}: {}", value);
    }
}

/// No live command serializes under a reserved op.
#[test]
fn no_command_uses_a_reserved_op() {
    for command in commands() {
        let op = op_of(&command);
        assert!(
            !crate::store::raft::command::RESERVED_OPS.contains(&op),
            "{op} is reserved"
        );
        let value = serde_json::to_value(&command).expect("serializes");
        assert_eq!(value["op"], op, "the sample's op is its serialized one");
    }
    let table = parse(TABLE);
    for op in crate::store::raft::command::RESERVED_OPS {
        assert!(
            !table
                .keys()
                .any(|path| path == op || path.starts_with(&format!("{op}."))),
            "{op} is reserved but fields.txt lists it"
        );
    }
}

/// Every path the table lists for an op is carried by some sample, so a
/// field's level is checked against a command that really serializes it.
#[test]
fn every_listed_command_path_is_in_a_sample() {
    let shape = shape();
    let table = parse(TABLE);
    let mut level_by_op: BTreeMap<&str, u16> = BTreeMap::new();
    for command in commands() {
        let level = level_by_op.entry(op_of(&command)).or_default();
        *level = (*level).max(command.version());
    }
    for (op, level) in level_by_op {
        let newest = shape
            .iter()
            .filter(|path| path.as_str() == op || path.starts_with(&format!("{op}.")))
            .map(|path| table[path.as_str()])
            .max()
            .unwrap_or(0);
        assert_eq!(level, newest, "{op}");
    }
}

#[test]
fn a_command_at_its_defaults_needs_only_its_variant() {
    let mut plain = stream();
    plain.routing = StreamRouting::Modulo;
    plain.incarnation = 0;
    plain.mount = None;
    assert_eq!(
        MetaCommand::CreateStream {
            needs_identity: false,
            names: false,
            stream: plain,
            incarnations: false
        }
        .version(),
        0
    );
    let mut unmounted = stream();
    unmounted.mount = None;
    assert_eq!(
        MetaCommand::CreateStream {
            needs_identity: false,
            names: false,
            stream: unmounted,
            incarnations: false
        }
        .version(),
        10
    );
    assert_eq!(
        MetaCommand::CreateStream {
            needs_identity: false,
            names: false,
            stream: stream(),
            incarnations: false
        }
        .version(),
        24
    );
    // A clear is a write too: an older member would not know to drop it.
    let clear = StreamPatchRequest {
        retention: None,
        consistency: None,
        delivery: None,
        durable: None,
        mount: Some(None),
    };
    let patch = |patch| MetaCommand::PatchStream {
        key: stream_key(),
        patch,
        fence: false,
    };
    assert_eq!(patch(clear).version(), 24);
    assert_eq!(
        patch(StreamPatchRequest {
            retention: None,
            consistency: None,
            delivery: None,
            durable: Some(true),
            mount: None,
        })
        .version(),
        0
    );

    let mut token = refresh_token();
    token.narrowing = None;
    token.rotated = None;
    token.chain_expires_at_secs = None;
    assert_eq!(MetaCommand::InsertRefreshToken { token }.version(), 0);
}

#[test]
fn map_keys_match_the_wildcard() {
    let labelled = MetaCommand::RegisterNode {
        node: Node {
            spec: NodeSpec {
                labels: BTreeMap::from([(s("rack"), s("7"))]),
                zone: None,
                ..node().spec
            },
            status: NodeStatus {
                features: BTreeSet::new(),
                storage_id: None,
                ..node().status
            },
            ..node()
        },
    };
    assert_eq!(labelled.version(), 0);
}

#[test]
fn a_dropped_field_is_named_and_an_empty_one_is_not() {
    let original = serde_json::json!({
        "stream": {"shards": 2, "routing": "jump_hash", "flag": false, "note": null},
        "list": [{"a": 1, "extra": {"deep": 1}}],
    });
    let decoded = serde_json::json!({
        "stream": {"shards": 2},
        "list": [{"a": 1}],
    });
    assert_eq!(
        dropped_fields(&original, &decoded),
        [s(".list[].extra"), s(".stream.routing")]
    );
    assert!(dropped_fields(&decoded, &decoded).is_empty());
}

/// Every `const NAME_LEVEL: <ty> = N;` declared anywhere under `store/`,
/// including values rustfmt wrapped onto the next line.
fn declared_levels() -> Vec<(String, u16)> {
    fn rust_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read store dir") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                rust_files(&path, out);
            } else if path.extension().is_some_and(|e| e == "rs")
                && path.file_name().is_some_and(|n| n != "tests.rs")
            {
                out.push(path);
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/store");
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    let mut found = Vec::new();
    for file in files {
        let source = std::fs::read_to_string(&file).expect("read source");
        let words: Vec<&str> = source.split_whitespace().collect();
        for at in 0..words.len() {
            if words[at] != "const" {
                continue;
            }
            // `const NAME_LEVEL: ty = N;` split on whitespace: NAME_LEVEL:, ty, =, N;
            let Some(name) = words.get(at + 1).and_then(|w| w.strip_suffix(':')) else {
                continue;
            };
            if !name.ends_with("_LEVEL") || words.get(at + 3) != Some(&"=") {
                continue;
            }
            let value = words.get(at + 4).map(|v| v.trim_end_matches(';'));
            let level = value
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(|| panic!("{name} in {} is not a literal level", file.display()));
            found.push((name.to_string(), level));
        }
    }
    found
}

/// Two features that each take the next level merge cleanly (the version
/// line is identical), so only a check on main sees the clash.
#[test]
fn no_two_features_claim_one_level() {
    let mut owner: BTreeMap<u16, String> = BTreeMap::new();
    for (name, level) in declared_levels() {
        if let Some(other) = owner.insert(level, name.clone()) {
            panic!(
                "{other} and {name} both claim metadata level {level}; \
                 give the newer feature the next free level and raise METADATA_VERSION"
            );
        }
    }
    assert!(owner.len() > 30, "the scan found too few level constants");
    let top = *owner.keys().max().expect("levels");
    assert!(
        top <= METADATA_VERSION,
        "{} is at level {top}, above METADATA_VERSION {METADATA_VERSION}",
        owner[&top]
    );
}

/// From level 11 on, a level is one feature, so the design doc's level
/// table names each level once.
#[test]
fn the_level_table_names_one_feature_per_level() {
    let doc = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/metadata-raft-design.md"
    ));
    let mut rows: BTreeMap<u16, String> = BTreeMap::new();
    let mut in_table = false;
    for line in doc.lines() {
        if line.starts_with("| Field | Level |") {
            in_table = true;
            continue;
        }
        if !in_table {
            continue;
        }
        if !line.starts_with('|') {
            break;
        }
        let cells: Vec<&str> = line.split('|').map(str::trim).collect();
        let Some(level) = cells.get(2).and_then(|cell| cell.parse::<u16>().ok()) else {
            continue;
        };
        if level < 11 {
            continue;
        }
        if let Some(other) = rows.insert(level, cells[1].to_string()) {
            panic!(
                "docs/metadata-raft-design.md lists level {level} for two features: \
                 {other} and {}",
                cells[1]
            );
        }
    }
    assert!(
        rows.contains_key(&METADATA_VERSION),
        "no row for METADATA_VERSION"
    );
}

/// **An issuer record from before `refresh_ttl_seconds` reads back
/// unchanged** (#3600): the field defaults to absent, which keeps the global
/// refresh TTL, and is not written back out, so the upsert keeps its old
/// level and an older member reads the same bytes. Setting it, to 0
/// included, needs level 59.
#[test]
fn an_issuer_record_without_a_refresh_ttl_is_unchanged() {
    let old = serde_json::json!({
        "issuer": "https://idp",
        "audiences": ["a"],
        "discovery_url": null,
        "jwks_url": "https://idp/j",
        "single_use_jti": true,
        "max_token_lifetime_seconds": 120,
        "claim_mappings": {"subject_claim": "sub", "groups_claim": null},
    });
    let issuer: IdpIssuerConfig = serde_json::from_value(old.clone()).expect("old record");
    assert_eq!(issuer.refresh_ttl_seconds, None);
    assert_eq!(serde_json::to_value(&issuer).expect("serializes"), old);
    let upsert = |issuer| MetaCommand::UpsertIdpIssuer {
        tenant_id: s("t"),
        issuer,
    };
    assert_eq!(upsert(issuer.clone()).version(), 43);
    for ttl in [0, 60] {
        let mut set = issuer.clone();
        set.refresh_ttl_seconds = Some(ttl);
        assert_eq!(upsert(set).version(), 59, "refresh_ttl_seconds {ttl}");
    }
}

/// **A refresh record from before `chain_expires_at_secs` reads back
/// unchanged** (#3600), as a sliding chain, and a write that leaves it unset
/// keeps its old level. A fixed end needs level 59.
#[test]
fn a_refresh_record_without_a_chain_end_is_unchanged() {
    let mut token = refresh_token();
    token.narrowing = None;
    token.rotated = None;
    token.chain_expires_at_secs = None;
    let old = serde_json::to_value(&token).expect("serializes");
    assert!(old.get("chain_expires_at_secs").is_none(), "{old}");
    let read: RefreshToken = serde_json::from_value(old.clone()).expect("old record");
    assert_eq!(read.chain_expires_at_secs, None);
    assert_eq!(serde_json::to_value(&read).expect("serializes"), old);
    token.chain_expires_at_secs = Some(5);
    assert_eq!(
        MetaCommand::InsertRefreshToken { token }.version(),
        crate::store::raft::command::CHAIN_END_LEVEL
    );
}
