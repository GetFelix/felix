//! `consistency`: what `Quorum` buys and what `Leader` costs, under one fault.

use anyhow::Result;

use crate::args::pace_from;
use crate::init_tracing;

mod on_raft;

/// What `Quorum` buys and what `Leader` costs, under the same fault.
///
/// The failover demo shows a quorum-acknowledged record surviving. This is its
/// counterpart, and the harder half to look at: the same fault applied to a
/// `Leader` stream loses an acknowledged record.
///
/// The fault is a leader cut off from its replicas — frozen followers, so the
/// leader is healthy and alone. Each stream's own followers are frozen in turn,
/// so neither run depends on the two streams happening to share a leader, and
/// the demo cannot flake on where placement put them.
pub(crate) async fn consistency(args: &[String]) -> Result<()> {
    init_tracing(false);
    let pace = pace_from(args)?;
    on_raft::consistency(pace).await
}
