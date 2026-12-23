//! Tenant key censuses: the key counter, each node's last census, and the
//! read-only check of whether a tenant key version could be retired. See
//! `docs/tenant-key-retirement-design.md`.
use super::{InMemoryStore, NodeState};
use crate::model::{
    KeyRetirement, RetireBlock, RetireBlockReason, RetireOutcome, RetiredEncryptionKey,
    TenantEncryptionKeys, TenantKeyCensus,
};
use crate::store::raft::TENANT_KEY_RETIRE_LEVEL;
use crate::store::{StoreError, StoreResult};

/// What a broker reports once it keeps a retired version it still needs
/// (the salvage rule). A node without it blocks every retire.
const RETIRE_FEATURE: &str = felix_common::fleet::TENANT_KEY_RETIRE.name();

/// Start the key counter at 1 if it has not started. Returns its value.
pub(super) async fn start_counter(store: &InMemoryStore) -> u64 {
    let mut counter = store.tenant_key_counter.write().await;
    counter.seq = counter.seq.max(1);
    counter.seq
}

/// Keep `census` as `node_id`'s, if it is from the node's current
/// registration and every `seq` it carries is one the store answered since
/// the last import.
pub(super) async fn record(
    store: &InMemoryStore,
    node_id: &str,
    census: TenantKeyCensus,
) -> StoreResult<()> {
    let mut nodes = store.nodes.write().await;
    let node = nodes
        .records
        .get(node_id)
        .ok_or_else(|| StoreError::NotFound("node".into()))?;
    if census.incarnation != node.status.incarnation
        || census.registered_at_millis != node.status.registered_at_millis
    {
        return Err(StoreError::Conflict(format!(
            "census of node {node_id} is from incarnation {} registered at {}, but the node \
             record is at incarnation {} registered at {}",
            census.incarnation,
            census.registered_at_millis,
            node.status.incarnation,
            node.status.registered_at_millis
        )));
    }
    if census.storage_id != node.status.storage_id {
        return Err(StoreError::Conflict(format!(
            "census of node {node_id} names storage id {:?}, but the node registered under {:?}",
            census.storage_id, node.status.storage_id
        )));
    }
    let counter = *store.tenant_key_counter.read().await;
    let seqs = std::iter::once(census.keys_seq).chain(census.behind.iter().map(|b| b.seq));
    for seq in seqs {
        if seq > counter.seq {
            return Err(StoreError::Conflict(format!(
                "census of node {node_id} names key seq {seq}, above the store's {}",
                counter.seq
            )));
        }
        // Taken against keys from before an import: what it says about a
        // version is about one the import may have put back.
        if seq < counter.floor {
            return Err(StoreError::Conflict(format!(
                "census of node {node_id} names key seq {seq}, from before the last import \
                 ({})",
                counter.floor
            )));
        }
    }
    nodes.censuses.insert(node_id.to_string(), census);
    Ok(())
}

/// Whether `tenant_id`'s version `kid` could be retired now, by the rules a
/// retire is checked against, and every node and reason that blocks it.
/// `level` is the group's metadata level, `None` while unknown.
pub(super) async fn retirement(
    store: &InMemoryStore,
    tenant_id: &str,
    kid: &str,
    level: Option<u16>,
) -> StoreResult<KeyRetirement> {
    // Nodes, then keys: the order a key add and a census take them in.
    let nodes = store.nodes.read().await;
    let all = store.tenant_encryption_keys.read().await;
    let keys = all
        .get(tenant_id)
        .ok_or_else(|| StoreError::NotFound("encryption keys".into()))?;
    check(&nodes, keys, tenant_id, kid, level)
}

/// Retire `tenant_id`'s version `kid` if [`check`] passes against the state
/// as it is now, at apply, so every member decides alike whatever the
/// proposer saw. The sealed form goes and a tombstone stays, and the key
/// counter goes up. A version already retired answers as retired again.
pub(super) async fn retire(
    store: &InMemoryStore,
    tenant_id: &str,
    kid: &str,
    at_secs: i64,
    level: u16,
) -> StoreResult<RetireOutcome> {
    let nodes = store.nodes.read().await;
    let mut all = store.tenant_encryption_keys.write().await;
    let keys = all
        .get_mut(tenant_id)
        .ok_or_else(|| StoreError::NotFound("encryption keys".into()))?;
    if keys.retired.iter().any(|gone| gone.kid == kid) {
        return Ok(RetireOutcome::AlreadyRetired { keys: keys.clone() });
    }
    let check = check(&nodes, keys, tenant_id, kid, Some(level))?;
    if !check.retirable {
        return Ok(RetireOutcome::Refused { check });
    }
    let at = keys
        .keys
        .iter()
        .position(|version| version.kid == kid)
        .ok_or_else(|| StoreError::NotFound("encryption key".into()))?;
    let version = keys.keys.remove(at);
    keys.retired.push(RetiredEncryptionKey {
        kid: version.kid,
        created_at_secs: version.created_at_secs,
        retired_at_secs: at_secs,
    });
    // A broker's census taken against keys from before this still counts:
    // the retire only takes a version away, it never makes one current.
    let mut counter = store.tenant_key_counter.write().await;
    counter.seq = counter.seq.max(1) + 1;
    Ok(RetireOutcome::Retired { keys: keys.clone() })
}

/// The retirement rules for version `kid` of `keys`, against `nodes`.
fn check(
    nodes: &NodeState,
    keys: &TenantEncryptionKeys,
    tenant_id: &str,
    kid: &str,
    level: Option<u16>,
) -> StoreResult<KeyRetirement> {
    if keys.retired.iter().any(|gone| gone.kid == kid) {
        return Ok(KeyRetirement {
            kid: kid.to_string(),
            retirable: false,
            blocking: Vec::new(),
            retired: true,
        });
    }
    let version = keys
        .keys
        .iter()
        .find(|version| version.kid == kid)
        .ok_or_else(|| StoreError::NotFound("encryption key".into()))?;
    let mut blocking = Vec::new();
    let block = |node_id: Option<&str>, reason| RetireBlock {
        node_id: node_id.map(str::to_string),
        reason,
        keyrings: None,
        offloaded: None,
    };
    let build = crate::store::raft::command::METADATA_VERSION;
    // Advisory at apply under Raft: the floor is already raised there, and
    // the proposer and leader refuse the command below 68.
    if level.is_none_or(|level| level.min(build) < TENANT_KEY_RETIRE_LEVEL) {
        blocking.push(block(None, RetireBlockReason::MetadataLevel));
    }
    if keys.current == kid {
        blocking.push(block(None, RetireBlockReason::Current));
    }
    // A version replaced before level 67 counts as replaced at 1, the first
    // seq any answer carries.
    let superseded = version.superseded_seq.max(1);
    let mut counted: Vec<_> = nodes
        .records
        .values()
        .filter(|node| !nodes.is_declared_dead(node))
        .collect();
    counted.sort_by(|a, b| a.node_id.cmp(&b.node_id));
    if counted.is_empty() {
        blocking.push(block(None, RetireBlockReason::NoNodes));
    }
    for node in counted {
        let id = Some(node.node_id.as_str());
        if !node.status.features.contains(RETIRE_FEATURE) {
            blocking.push(block(id, RetireBlockReason::OldBuild));
        }
        let Some(census) = nodes.censuses.get(&node.node_id) else {
            blocking.push(block(id, RetireBlockReason::NeverReported));
            continue;
        };
        if census.seq_for(tenant_id) < superseded {
            blocking.push(block(id, RetireBlockReason::ReportPredatesRotation));
        }
        if !census.complete {
            blocking.push(block(id, RetireBlockReason::Incomplete));
        }
        if let Some(held) = census.older.iter().find(|held| held.kid == kid) {
            // Listed with nothing counted still blocks: counting too much
            // only delays a retire.
            if held.keyrings > 0 || held.offloaded == 0 {
                blocking.push(RetireBlock {
                    keyrings: Some(held.keyrings),
                    ..block(id, RetireBlockReason::HoldsKeyrings)
                });
            }
            if held.offloaded > 0 {
                blocking.push(RetireBlock {
                    offloaded: Some(held.offloaded),
                    ..block(id, RetireBlockReason::HoldsOffloaded)
                });
            }
        }
        if census
            .unsure_tenants
            .iter()
            .any(|tenant| tenant == tenant_id)
        {
            blocking.push(block(id, RetireBlockReason::Unsure));
        }
    }
    Ok(KeyRetirement {
        kid: kid.to_string(),
        retirable: blocking.is_empty(),
        blocking,
        retired: false,
    })
}
