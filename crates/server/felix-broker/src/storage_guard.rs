//! Whether this broker takes new data: the disk guard, and what a tenant or
//! namespace at its storage quota may still do.
//!
//! Only a shard's leader asks, and it asks before a write enters the log. A
//! follower appends whatever its leader sends, so members never differ over
//! an entry. The guard holds only what the node tells it: a broker with no
//! disk reserve and no quotas refuses nothing.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};

use crate::error::{BrokerError, Result};

mod quota;
use quota::TenantQuotaState;
pub use quota::{
    HOLD_HIGH_DURATION, LocalShardSample, MIN_SHARD_STORAGE_BYTES, NamespaceAnswerInput,
    PendingWrite, ShardAnswerInput, ShardQuotaKey, StorageAnswerInput, TenantAnswerInput,
};

/// How long a leader remembers which other nodes reported a low disk before
/// falling back to its own disk alone (docs/tenant-storage-quotas-design.md).
pub(crate) const PEER_LOW_DISK_EXPIRY: Duration = Duration::from_secs(30);

/// The most a tenant is short of its limit when it counts as full.
const MAX_FULL_MARGIN: u64 = 64 * 1024 * 1024;
/// The bounds of the group allowance, one sixteenth of the limit.
const MIN_GROUP_ALLOWANCE: u64 = 1024 * 1024;
const MAX_GROUP_ALLOWANCE: u64 = 1024 * 1024 * 1024;

/// Which limit refused a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
pub enum StorageLimit {
    #[error("the tenant is at its storage quota")]
    Tenant,
    #[error("the namespace is at its storage quota")]
    Namespace,
    #[error("this broker's disk is below its reserve")]
    Disk,
}

impl StorageLimit {
    /// The `scope` label of `felix_tenant_storage_refused_total`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tenant => "tenant",
            Self::Namespace => "namespace",
            Self::Disk => "disk",
        }
    }
}

/// How much of its reserve the broker's disk still has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum DiskRoom {
    /// The reserve is whole, or none is set.
    #[default]
    Enough = 0,
    /// Free space is below the reserve: new data is refused.
    Low = 1,
    /// Half of the reserve is gone: polls, discards and group deletes are
    /// refused too, for every tenant.
    HalfGone = 2,
}

/// A consumer group request that a full tenant or a low disk can refuse.
/// Acks, nacks, extensions, dead letters and planned transfers are not here:
/// they always pass, so that work already handed out can finish.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupRequest {
    /// A seek, a redrive, a configure or an explicit create that writes. It
    /// frees nothing, and could be repeated to write without publishing.
    Reposition,
    /// A poll, a discard or a group delete.
    Consume,
}

type RefusalObserver = Box<dyn Fn(&str, StorageLimit) + Send + Sync>;

#[derive(Default)]
struct PeerDiskState {
    low_nodes: HashSet<String>,
    updated_at: Option<Instant>,
}

type ShardDiskKey = (String, String, String, bool, u32);

/// See the module docs. Shared by everything on a broker that starts a write.
#[derive(Default)]
pub struct StorageGuard {
    disk: AtomicU8,
    self_node: OnceLock<String>,
    /// Whether `peer_disk` holds any low-disk peer nodes, so the hot publish
    /// path takes no lock when every peer has room.
    any_peer_low: AtomicBool,
    peer_disk: RwLock<PeerDiskState>,
    shard_members: RwLock<HashMap<ShardDiskKey, Vec<String>>>,
    /// Whether `quotas` holds at least one tenant or namespace with a limit,
    /// so the hot publish path takes no lock when no storage quota is set.
    any_quota: AtomicBool,
    quotas: RwLock<HashMap<String, Arc<Mutex<TenantQuotaState>>>>,
    /// Woken when this broker starts leading a shard of a tenant that has a
    /// storage limit, so the usage reporter sends a report immediately.
    leader_report_wake: Arc<tokio::sync::Notify>,
    /// Whether `tenants` holds a full tenant or namespace, so a group request
    /// on a broker without one takes no lock.
    any_full: AtomicBool,
    tenants: RwLock<HashMap<String, FullTenant>>,
    refused: OnceLock<RefusalObserver>,
}

#[derive(Default)]
struct FullTenant {
    tenant: Option<Full>,
    namespaces: HashMap<String, Full>,
}

/// A tenant or namespace close to its limit.
struct Full {
    limit: u64,
    /// Group bytes this broker wrote since it became full, on every copy.
    group_bytes: AtomicU64,
}

impl Full {
    fn spent(&self) -> bool {
        self.group_bytes.load(Ordering::Relaxed) >= group_allowance(self.limit)
    }
}

fn group_allowance(limit: u64) -> u64 {
    (limit / 16).clamp(MIN_GROUP_ALLOWANCE, MAX_GROUP_ALLOWANCE)
}

impl std::fmt::Debug for StorageGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StorageGuard")
            .field("disk", &self.disk_room())
            .field("any_peer_low", &self.any_peer_low.load(Ordering::Relaxed))
            .field("any_full", &self.any_full.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl StorageGuard {
    /// Call `observer` with the tenant and the limit at each refusal. Only
    /// the first call counts.
    pub fn observe_refusals(&self, observer: impl Fn(&str, StorageLimit) + Send + Sync + 'static) {
        let _ = self.refused.set(Box::new(observer));
    }

    /// Record this broker's node id so peer low-disk majority checks consult
    /// local disk state for this broker itself.
    pub fn set_self_node(&self, node_id: String) {
        let _ = self.self_node.set(node_id);
    }

    /// Record the member node ids assigned to one durable shard for peer
    /// low-disk majority checks.
    pub fn set_shard_members(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        is_cache: bool,
        shard: u32,
        members: Vec<String>,
    ) {
        self.shard_members.write().insert(
            (
                tenant.to_owned(),
                namespace.to_owned(),
                stream.to_owned(),
                is_cache,
                shard,
            ),
            members,
        );
    }

    /// Remove the member record for a closed or unassigned shard.
    pub fn remove_shard_members(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        is_cache: bool,
        shard: u32,
    ) {
        self.shard_members.write().remove(&(
            tenant.to_owned(),
            namespace.to_owned(),
            stream.to_owned(),
            is_cache,
            shard,
        ));
    }

    /// What the last look at the disk found.
    pub fn set_disk_room(&self, room: DiskRoom) {
        self.disk.store(room as u8, Ordering::Relaxed);
    }

    pub fn disk_room(&self) -> DiskRoom {
        match self.disk.load(Ordering::Relaxed) {
            0 => DiskRoom::Enough,
            1 => DiskRoom::Low,
            _ => DiskRoom::HalfGone,
        }
    }

    /// Record the nodes the control plane's latest storage-usage answer named
    /// as low on disk, stamped at `at`.
    pub fn set_low_disk_peers(&self, low_nodes: impl IntoIterator<Item = String>, at: Instant) {
        let set: HashSet<String> = low_nodes.into_iter().collect();
        let any = !set.is_empty();
        let mut peer = self.peer_disk.write();
        peer.low_nodes = set;
        peer.updated_at = Some(at);
        self.any_peer_low.store(any, Ordering::Relaxed);
    }

    /// Whether fewer than a majority of `members` are not low on disk, using
    /// the latest answer while it is younger than [`PEER_LOW_DISK_EXPIRY`].
    /// Once the answer ages past 30 s, other nodes are forgotten and this
    /// returns `false` so the leader relies on its own disk alone.
    pub fn peer_disk_low_for(
        &self,
        members: &[String],
        self_node: Option<&str>,
        now: Instant,
    ) -> bool {
        if !self.any_peer_low.load(Ordering::Relaxed) || members.is_empty() {
            return false;
        }
        let peer = self.peer_disk.read();
        let Some(updated_at) = peer.updated_at else {
            return false;
        };
        if now.saturating_duration_since(updated_at) >= PEER_LOW_DISK_EXPIRY {
            return false;
        }
        let self_low = self.disk_room() != DiskRoom::Enough;
        let not_low = members
            .iter()
            .filter(|member| {
                if self_node == Some(member.as_str()) {
                    !self_low
                } else {
                    !peer.low_nodes.contains(member.as_str())
                }
            })
            .count();
        let majority = members.len() / 2 + 1;
        not_low < majority
    }

    /// Refuse new data for `tenant` while this broker's disk is low. Ask
    /// before the write has any effect: a refusal must take no offset and no
    /// sequence.
    pub fn admit_write(&self, tenant: &str) -> Result<()> {
        if self.disk_room() == DiskRoom::Enough {
            return Ok(());
        }
        Err(self.refuse(tenant, StorageLimit::Disk))
    }

    /// Refuse new data for `tenant` on a shard with `members` when this
    /// broker's own disk is low or when fewer than a majority of `members`
    /// are not low on disk.
    pub fn admit_write_for_members(
        &self,
        tenant: &str,
        members: &[String],
        self_node: Option<&str>,
    ) -> Result<()> {
        self.admit_write(tenant)?;
        if self.peer_disk_low_for(members, self_node, Instant::now()) {
            return Err(self.refuse(tenant, StorageLimit::Disk));
        }
        Ok(())
    }

    /// Refuse new data on one durable shard when this broker's own disk is low
    /// or fewer than a majority of the shard's known members are not low on
    /// disk. Takes no lock when every peer has room.
    pub fn admit_write_for_shard(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        is_cache: bool,
        shard: u32,
    ) -> Result<()> {
        self.admit_write(tenant)?;
        if !self.any_peer_low.load(Ordering::Relaxed) {
            return Ok(());
        }
        let members = self
            .shard_members
            .read()
            .get(&(
                tenant.to_owned(),
                namespace.to_owned(),
                stream.to_owned(),
                is_cache,
                shard,
            ))
            .cloned();
        if let Some(members) = members
            && self.peer_disk_low_for(
                &members,
                self.self_node.get().map(String::as_str),
                Instant::now(),
            )
        {
            return Err(self.refuse(tenant, StorageLimit::Disk));
        }
        Ok(())
    }

    /// Whether a group request on a durable shard may start. Ask before it
    /// claims or writes anything: one poll can write
    /// several entries, and refusing one of those would fail it halfway.
    pub fn admit_group(&self, tenant: &str, namespace: &str, request: GroupRequest) -> Result<()> {
        if let Some(limit) = self.full(tenant, namespace, request) {
            return Err(self.refuse(tenant, limit));
        }
        let refused = match request {
            GroupRequest::Reposition => self.disk_room() != DiskRoom::Enough,
            GroupRequest::Consume => self.disk_room() == DiskRoom::HalfGone,
        };
        if refused {
            return Err(self.refuse(tenant, StorageLimit::Disk));
        }
        Ok(())
    }

    /// The quota that refuses `request`, if one does.
    fn full(&self, tenant: &str, namespace: &str, request: GroupRequest) -> Option<StorageLimit> {
        if !self.any_full.load(Ordering::Relaxed) {
            return None;
        }
        let refuses = |full: &Full| request == GroupRequest::Reposition || full.spent();
        let tenants = self.tenants.read();
        let full = tenants.get(tenant)?;
        if full.tenant.as_ref().is_some_and(refuses) {
            return Some(StorageLimit::Tenant);
        }
        full.namespaces
            .get(namespace)
            .is_some_and(refuses)
            .then_some(StorageLimit::Namespace)
    }

    fn refuse(&self, tenant: &str, limit: StorageLimit) -> BrokerError {
        if let Some(observer) = self.refused.get() {
            observer(tenant, limit);
        }
        BrokerError::StorageRefused { limit }
    }

    /// Count `bytes()` of group entries written for `tenant`, over all
    /// copies, against its allowance. Counted only while the tenant or the
    /// namespace is full.
    pub fn wrote_group_bytes(&self, tenant: &str, namespace: &str, bytes: impl FnOnce() -> u64) {
        if !self.any_full.load(Ordering::Relaxed) {
            return;
        }
        let tenants = self.tenants.read();
        let Some(full) = tenants.get(tenant) else {
            return;
        };
        let meters = full.tenant.iter().chain(full.namespaces.get(namespace));
        let bytes = bytes();
        for meter in meters {
            meter.group_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    /// Give back `bytes` a purge freed of `tenant`'s logs, over all copies,
    /// so that a tenant that trims what its groups have finished can go on
    /// polling.
    pub fn freed_bytes(&self, tenant: &str, namespace: &str, bytes: u64) {
        if !self.any_full.load(Ordering::Relaxed) {
            return;
        }
        let tenants = self.tenants.read();
        let Some(full) = tenants.get(tenant) else {
            return;
        };
        for meter in full.tenant.iter().chain(full.namespaces.get(namespace)) {
            let _ = meter
                .group_bytes
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    Some(used.saturating_sub(bytes))
                });
        }
    }

    /// Judge whether `tenant`, or its `namespace` when one is named, is full
    /// at `estimate` bytes of `limit`. It becomes full within one margin of
    /// the limit, and stops only on a `new_total`, two margins below it, so
    /// this broker's own estimate cannot make it flap.
    pub fn judge_full(
        &self,
        tenant: &str,
        namespace: Option<&str>,
        estimate: u64,
        limit: u64,
        new_total: bool,
    ) {
        let margin = (limit / 16).min(MAX_FULL_MARGIN);
        let fills = estimate >= limit - margin;
        let clears = new_total && estimate < limit - 2 * margin;
        // Most calls are for a tenant that is not full and stays so.
        if !fills && !self.any_full.load(Ordering::Relaxed) {
            return;
        }
        if clears {
            return self.not_full(tenant, namespace);
        }
        let mut tenants = self.tenants.write();
        let known = match namespace {
            None => tenants
                .get_mut(tenant)
                .and_then(|full| full.tenant.as_mut()),
            Some(namespace) => tenants
                .get_mut(tenant)
                .and_then(|full| full.namespaces.get_mut(namespace)),
        };
        match known {
            // The limit may have moved; what was metered stands.
            Some(full) => full.limit = limit,
            None if fills => {
                let full = Full {
                    limit,
                    group_bytes: AtomicU64::new(0),
                };
                let entry = tenants.entry(tenant.to_owned()).or_default();
                match namespace {
                    None => entry.tenant = Some(full),
                    Some(namespace) => {
                        entry.namespaces.insert(namespace.to_owned(), full);
                    }
                }
                self.any_full.store(true, Ordering::Relaxed);
            }
            None => {}
        }
    }

    /// `tenant`, or its `namespace` when one is named, is not full: it has
    /// room again, its limit was cleared, or it was deleted. Its meter goes.
    pub fn not_full(&self, tenant: &str, namespace: Option<&str>) {
        let mut tenants = self.tenants.write();
        if let Some(full) = tenants.get_mut(tenant) {
            match namespace {
                None => full.tenant = None,
                Some(namespace) => {
                    full.namespaces.remove(namespace);
                }
            }
            if full.tenant.is_none() && full.namespaces.is_empty() {
                tenants.remove(tenant);
            }
        }
        self.any_full.store(!tenants.is_empty(), Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests;
