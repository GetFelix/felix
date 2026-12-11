//! One broker process: its addresses, its data directory, and the child
//! handle the harness stops it through.

mod logs;
mod spawn;

pub(crate) use logs::FAILURE_LOG_LINES;
pub(crate) use spawn::spawn_broker;
pub use spawn::{broker_binary, built_binary};

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, ExitStatus};

/// One broker process.
pub struct BrokerNode {
    pub node_id: String,
    /// Where clients publish and subscribe.
    pub client_addr: SocketAddr,
    /// Where the internal listener binds. Peers dial this, or its proxy in a
    /// cluster started with
    /// [`ClusterConfig::proxy_links`](crate::ClusterConfig::proxy_links).
    pub internal_addr: SocketAddr,
    pub metrics_addr: SocketAddr,
    /// The Kafka listener's advertised `host:port`, when the cluster was
    /// started with [`ClusterConfig::kafka`](crate::ClusterConfig::kafka).
    pub kafka_addr: Option<String>,
    pub data_dir: PathBuf,
    /// The ports picked for [`ClusterConfig::tcp_listeners`](crate::ClusterConfig::tcp_listeners),
    /// by env var name.
    tcp_ports: Vec<(String, u16)>,
    /// Whether the ports were pinned by the caller rather than picked, so a
    /// respawn after a lost port race keeps them.
    fixed_ports: bool,
    /// `None` once the node has been stopped.
    process: Option<Child>,
}

impl BrokerNode {
    /// The port this broker was given for the listener named by `env_var` in
    /// [`ClusterConfig::tcp_listeners`](crate::ClusterConfig::tcp_listeners).
    pub fn tcp_port(&self, env_var: &str) -> Option<u16> {
        self.tcp_ports
            .iter()
            .find(|(name, _)| name == env_var)
            .map(|(_, port)| *port)
    }

    /// This broker's process id, while it is running.
    ///
    /// For measurement: attributing CPU to the broker rather than to the
    /// process driving it is the difference between "the broker is the
    /// bottleneck" and "the generator is".
    pub fn pid(&self) -> Option<u32> {
        self.process.as_ref().map(|child| child.id())
    }

    /// Whether the harness still holds this broker's process, i.e. has not
    /// stopped or killed it.
    pub fn is_running(&self) -> bool {
        self.process.is_some()
    }

    /// The exit status if this broker has already stopped.
    ///
    /// A broker that refuses its configuration exits within milliseconds. Left
    /// unchecked, that becomes a readiness timeout tens of seconds later that
    /// says nothing about why.
    pub(crate) fn exited(&mut self) -> Option<ExitStatus> {
        self.process.as_mut()?.try_wait().ok().flatten()
    }

    /// Where this broker keeps its logs: the directory its durable storage
    /// and cache are rooted in, inside [`Self::data_dir`].
    pub fn storage_dir(&self) -> PathBuf {
        storage_dir(&self.data_dir)
    }

    /// The certificate the broker generated for its client listeners, QUIC
    /// and Kafka alike, as PEM: what a client trusts to verify it. A new one
    /// on every start.
    pub fn client_certificate(&self) -> PathBuf {
        self.data_dir.join(CLIENT_CERTIFICATE)
    }

    /// The (client, internal) addresses to respawn on: the same ones if the
    /// caller pinned them, else `None` for fresh picks.
    pub(crate) fn pinned_ports(&self) -> Option<(SocketAddr, SocketAddr)> {
        self.fixed_ports
            .then_some((self.client_addr, self.internal_addr))
    }

    /// Take the child handle, leaving the node stopped. `None` if it already was.
    pub(crate) fn take_process(&mut self) -> Option<Child> {
        self.process.take()
    }
}

/// Where a broker exports its generated client certificate, in its data dir.
pub(crate) const CLIENT_CERTIFICATE: &str = "broker-cert.pem";

/// Where a broker's storage is rooted. A directory of its own, so the fault
/// files, logs and certificates beside it are not part of what a simulated
/// power loss rebuilds.
pub(crate) fn storage_dir(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("storage")
}

/// Where a broker told to lose power builds the storage a reboot would find.
pub(crate) fn power_loss_image(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("power-loss-image")
}

/// Where a broker's test-only clock skew lives. See `felix_common::clock::fault`.
pub(crate) fn clock_fault_file(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("clock-fault")
}

/// Where a broker's test-only list of withheld voter changes lives. See
/// felix-replication's `raft/withhold.rs`.
pub(crate) fn withhold_file(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("raft-withhold")
}

/// Where a broker's test-only disk faults live. See `felix_storage::fault`.
pub(crate) fn storage_fault_file(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("storage-fault")
}

/// Where a broker's test-only boot id lives. Without the file the broker reads
/// its machine's; [`new_boot`] writes one, as a machine restart would give.
pub(crate) fn boot_id_file(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("boot-id")
}

/// Give the broker in `data_dir` a boot id no start before had, so its next
/// start judges an unclean stop as a machine crash, not a process crash.
pub(crate) fn new_boot(data_dir: impl AsRef<Path>) -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static BOOTS: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as u64)
        .unwrap_or_default();
    let path = boot_id_file(data_dir);
    let id = format!("{nanos:016x}{:016x}", BOOTS.fetch_add(1, Ordering::Relaxed));
    std::fs::write(&path, id).map_err(|err| anyhow::anyhow!("write {}: {err}", path.display()))
}

/// Where a broker's test-only partition list lives.
///
/// Under the data directory, so it is cleaned up with the cluster and a broker
/// the harness restarts keeps the same one.
pub(crate) fn partition_file(data_dir: impl AsRef<Path>) -> PathBuf {
    data_dir.as_ref().join("peer-partition")
}

/// Put `body` at `path` by rename, so a broker reading the file sees the old
/// contents or the new and never the empty file between a truncate and a
/// write. An empty partition file means "severed from nobody".
///
/// Each call stages under its own name, so two writers of one file cannot
/// rename each other's half-written copy.
pub(crate) fn replace_file(path: &Path, body: &str) -> anyhow::Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static STAGED: AtomicU64 = AtomicU64::new(0);
    let mut staged = path.as_os_str().to_owned();
    staged.push(format!(
        ".staged-{}-{}",
        std::process::id(),
        STAGED.fetch_add(1, Ordering::Relaxed)
    ));
    let staged = PathBuf::from(staged);
    std::fs::write(&staged, body)
        .map_err(|err| anyhow::anyhow!("write {}: {err}", staged.display()))?;
    std::fs::rename(&staged, path)
        .map_err(|err| anyhow::anyhow!("replace {}: {err}", path.display()))
}

#[cfg(test)]
mod tests;
