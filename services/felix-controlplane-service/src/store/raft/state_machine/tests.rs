//! State machine tests. The helpers here build the entities and the
//! all-commands script the themes share.
mod commands;
mod determinism;
mod identity;
mod raft_floors;
mod raft_targets;
mod retries;

use std::collections::BTreeMap;
use std::sync::Arc;

use super::*;
use crate::auth::idp_registry::{ClaimMappings, IdpIssuerConfig};
use crate::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use crate::model::{
    Cache, ConsistencyLevel, DeliveryGuarantee, Namespace, NamespaceKey, Node, NodeCapacity,
    NodeLifecycle, NodeSpec, NodeStatus, RetentionPolicy, Stream, StreamKey, StreamKind, Tenant,
};
use crate::store::memory::InMemoryStore;
use crate::store::raft::command::{
    COMMAND_VERSION, MetaCommand, MetaError, MetaResponse, decode_command, decode_result,
    encode_command,
};
use crate::store::{ControlPlaneStore, StoreConfig};

fn machine() -> MetadataStateMachine {
    machine_with(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    })
}

fn machine_with(config: StoreConfig) -> MetadataStateMachine {
    MetadataStateMachine::new(Arc::new(InMemoryStore::new(config)))
}

fn tenant(id: &str) -> Tenant {
    Tenant {
        tenant_id: id.to_string(),
        display_name: format!("Tenant {id}"),
    }
}

fn namespace(tenant_id: &str, namespace: &str) -> Namespace {
    Namespace {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        display_name: namespace.to_string(),
    }
}

fn stream(tenant_id: &str, namespace: &str, name: &str) -> Stream {
    Stream {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: name.to_string(),
        kind: StreamKind::Stream,
        shards: 1,
        replication_factor: 1,
        retention: RetentionPolicy {
            max_age_seconds: Some(3_600),
            max_size_bytes: None,
        },
        consistency: ConsistencyLevel::Leader,
        delivery: DeliveryGuarantee::AtLeastOnce,
        durable: false,
        region: None,
        routing: Default::default(),
        incarnation: 0,
        mount: None,
    }
}

fn cache(tenant_id: &str, namespace: &str, name: &str) -> Cache {
    Cache {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        cache: name.to_string(),
        display_name: name.to_string(),
        shards: 1,
        replication_factor: 1,
        consistency: crate::model::ConsistencyLevel::Leader,
        incarnation: 0,
    }
}

fn node(id: &str, port: u16) -> Node {
    Node {
        node_id: id.to_string(),
        spec: NodeSpec {
            advertise_addr: format!("10.0.0.9:{port}"),
            client_addr: None,
            kafka_addr: None,
            region: "local".to_string(),
            zone: None,
            labels: BTreeMap::new(),
            capacity: NodeCapacity {
                max_shards: Some(64),
                weight: 1,
            },
        },
        status: NodeStatus {
            lifecycle: NodeLifecycle::Live,
            last_heartbeat_at_millis: 1_000,
            registered_at_millis: 1_000,
            incarnation: 0,
            features: Default::default(),
            storage_id: None,
        },
    }
}

/// Deterministic key material: the fixture stands where propose-time
/// generation stands in production, which is the point — randomness enters
/// through the command, never inside apply.
fn shard_assignment(
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    leader: &str,
) -> crate::model::ShardAssignment {
    crate::model::ShardAssignment {
        key: crate::model::ShardKey {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard: 0,
            kind: crate::model::ShardKind::Stream,
        },
        leader: leader.to_string(),
        replicas: Vec::new(),
        generation: 0,
        state: crate::model::ShardState::Assigning,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft_copy_ids: Default::default(),
        raft_target_counter: 0,
        raft_target: None,
        raft_floor: None,
        raft_formed: None,
        raft_voters: None,
        raft_seed: None,
        raft_bases: None,
        raft_leader: None,
        raft_ordered: None,
    }
}

/// A report that `broker-1` holds all of the shard's log.
fn replica_report(
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    reported_at_millis: u64,
) -> crate::model::ReplicaReport {
    crate::model::ReplicaReport {
        inherited_storage: Default::default(),
        given_up: false,
        counter_offsets: Default::default(),
        key: shard_assignment(tenant_id, namespace, stream, "broker-0").key,
        generation: 0,
        caught_up: ["broker-1".to_string()].into(),
        offsets: [("broker-1".to_string(), 42)].into(),
        reported_at_millis,
        drained: false,
        leader_offset: Some(42),
        halted: Default::default(),
        stream_incarnation: None,
        by_round: false,
        leader_incarnation: None,
        leader: None,
        node_incarnations: Default::default(),
        follower_storage: Default::default(),
        joint_start_acked: None,
        refused: None,
        holds_start: Default::default(),
    }
}

fn fixed_keys(seed: u8) -> crate::auth::felix_token::TenantSigningKeys {
    let private = [seed; 32];
    let signing = ed25519_dalek::SigningKey::from_bytes(&private);
    crate::auth::felix_token::TenantSigningKeys {
        current: crate::auth::felix_token::SigningKey {
            kid: format!("kid-{seed}"),
            alg: jsonwebtoken::Algorithm::EdDSA,
            private_key: private,
            public_key: signing.verifying_key().to_bytes(),
        },
        previous: Vec::new(),
    }
}

/// Every command variant at least once, with the order-sensitive spots
/// stressed: many nodes registered before one expiry sweep, and a tenant
/// with several namespaces, streams, and caches deleted in one cascade.
fn script() -> Vec<MetaCommand> {
    let mut commands = Vec::new();
    for t in ["t-a", "t-b", "t-c"] {
        commands.push(MetaCommand::CreateTenant { tenant: tenant(t) });
        for ns in ["ns-1", "ns-2", "ns-3"] {
            commands.push(MetaCommand::CreateNamespace {
                namespace: namespace(t, ns),
            });
            commands.push(MetaCommand::CreateStream {
                needs_identity: false,
                names: false,
                stream: stream(t, ns, "orders"),
                incarnations: false,
            });
            commands.push(MetaCommand::CreateStream {
                needs_identity: false,
                names: false,
                stream: stream(t, ns, "events"),
                incarnations: false,
            });
            commands.push(MetaCommand::CreateCache {
                needs_identity: false,
                names: false,
                cache: cache(t, ns, "primary"),
                incarnations: false,
            });
        }
    }
    for i in 0..8u16 {
        commands.push(MetaCommand::RegisterNode {
            node: node(&format!("broker-{i}"), 7_000 + i),
        });
        commands.push(MetaCommand::RecordNodeHeartbeat {
            node_id: format!("broker-{i}"),
            incarnation: 1,
            at_millis: 2_000 + u64::from(i % 2) * 10_000,
        });
    }
    // Half the fleet expires in one command: eight change events take their
    // seqs inside a single apply, which is where iteration order would leak.
    commands.push(MetaCommand::ExpireStaleNodes {
        expiry_before_millis: 5_000,
    });
    commands.push(MetaCommand::SetNodeLifecycle {
        node_id: "broker-1".to_string(),
        lifecycle: NodeLifecycle::Draining,
    });
    // The soft-state pair: a checkpoint of heartbeats, and the leader's
    // named expiry, listed out of order and with one stale incarnation.
    commands.push(MetaCommand::CheckpointHeartbeats {
        beats: (0..8u16)
            .map(|i| crate::store::raft::command::HeartbeatSeen {
                node_id: format!("broker-{i}"),
                incarnation: 1,
                at_millis: 20_000 + u64::from(i),
            })
            .collect(),
    });
    commands.push(MetaCommand::ExpireNodes {
        nodes: [("broker-5", 0), ("broker-3", 0), ("broker-7", 1)]
            .into_iter()
            .map(
                |(node_id, incarnation)| crate::store::raft::command::NodeIncarnation {
                    node_id: node_id.to_string(),
                    incarnation,
                },
            )
            .collect(),
    });
    // Conditional assignment writes, one of them stale: whether it lands is
    // decided by prior state alone, so every replica decides the same.
    for (leader, expected_generation) in [
        ("broker-0", None),
        ("broker-2", None),
        ("broker-2", Some(0)),
    ] {
        commands.push(MetaCommand::PutShardAssignmentIf {
            seq_generation: false,
            assignment: shard_assignment("t-a", "ns-1", "orders", leader),
            expected_generation,
        });
    }
    commands.push(MetaCommand::RecordReplicaReport {
        report: replica_report("t-a", "ns-1", "orders", 1_000),
        leader: None,
        readmit: false,
    });
    commands.push(MetaCommand::UpsertIdpIssuer {
        tenant_id: "t-a".to_string(),
        issuer: IdpIssuerConfig {
            issuer: "https://issuer.example.com".to_string(),
            audiences: vec!["felix".to_string()],
            discovery_url: None,
            jwks_url: Some("https://issuer.example.com/jwks".to_string()),
            claim_mappings: ClaimMappings {
                subject_claim: "sub".to_string(),
                groups_claim: None,
            },
            ..Default::default()
        },
    });
    commands.push(MetaCommand::AddRbacPolicy {
        tenant_id: "t-a".to_string(),
        policy: PolicyRule {
            subject: "role:reader".to_string(),
            object: "tenant:t-a".to_string(),
            action: "rbac.view".to_string(),
        },
    });
    commands.push(MetaCommand::AddRbacGrouping {
        tenant_id: "t-a".to_string(),
        grouping: GroupingRule {
            user: "p:reader".to_string(),
            role: "role:reader".to_string(),
        },
    });
    commands.push(MetaCommand::SetTenantSigningKeys {
        tenant_id: "t-b".to_string(),
        keys: fixed_keys(9),
    });
    commands.push(MetaCommand::BootstrapTenantAuth {
        tenant_id: "t-a".to_string(),
        seed: crate::store::TenantAuthSeed {
            issuers: Vec::new(),
            policies: vec![PolicyRule {
                subject: "role:tenant-admin".to_string(),
                object: "tenant:t-a".to_string(),
                action: "tenant.manage".to_string(),
            }],
            groupings: vec![GroupingRule {
                user: "p:admin".to_string(),
                role: "role:tenant-admin".to_string(),
            }],
            signing_keys: fixed_keys(3),
        },
    });
    commands.push(MetaCommand::RemoveRbacGrouping {
        tenant_id: "t-a".to_string(),
        grouping: GroupingRule {
            user: "p:reader".to_string(),
            role: "role:reader".to_string(),
        },
    });
    commands.push(MetaCommand::RemoveRbacPolicy {
        tenant_id: "t-a".to_string(),
        policy: PolicyRule {
            subject: "role:reader".to_string(),
            object: "tenant:t-a".to_string(),
            action: "rbac.view".to_string(),
        },
    });
    commands.push(MetaCommand::StageSigningKey {
        tenant_id: "t-b".to_string(),
        key: fixed_keys(10).current,
    });
    commands.push(MetaCommand::ActivateSigningKey {
        tenant_id: "t-b".to_string(),
        kid: "kid-10".to_string(),
    });
    commands.push(MetaCommand::RetireSigningKey {
        tenant_id: "t-b".to_string(),
        kid: "kid-9".to_string(),
    });
    for id in ["rt-2", "rt-1"] {
        commands.push(MetaCommand::InsertRefreshToken {
            token: crate::auth::refresh_token::RefreshToken {
                token_id: id.to_string(),
                tenant_id: "t-a".to_string(),
                principal_id: "p:admin".to_string(),
                groups: Vec::new(),
                secret_hash: "hash".to_string(),
                family_id: "family".to_string(),
                issued_at_secs: 1_000,
                expires_at_secs: 10_000,
                used: false,
                revoked: false,
                narrowing: None,
                rotated: None,
            },
        });
    }
    // A cascade across nine namespaces, six streams, three caches — all of
    // whose delete events take seqs inside one apply.
    commands.push(MetaCommand::DeleteTenant {
        names: false,
        unassign: false,
        tenant_id: "t-c".to_string(),
        take_shards: true,
        incarnations: false,
        fence: false,
    });
    commands.push(MetaCommand::DeleteStream {
        names: false,
        fence: false,
        unassign: false,
        key: StreamKey {
            tenant_id: "t-a".to_string(),
            namespace: "ns-1".to_string(),
            stream: "events".to_string(),
        },
        take_reports: true,
        incarnations: false,
    });
    commands.push(MetaCommand::DeleteNamespace {
        names: false,
        fence: false,
        unassign: false,
        key: NamespaceKey {
            tenant_id: "t-b".to_string(),
            namespace: "ns-2".to_string(),
        },
        take_shards: false,
        incarnations: false,
    });
    commands
}

async fn run_script(machine: &MetadataStateMachine) {
    for command in script() {
        // Through the byte layer, exactly as Raft feeds it.
        let response =
            crate::raft::AppStateMachine::apply(machine, &encode_command(&command)).await;
        decode_result(&response)
            .expect("every scripted response decodes")
            .expect("every scripted command succeeds");
    }
}
