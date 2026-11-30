//! The v0.7 harness has no Raft member in a shard's view: every view is term 0.

use felix_wire::ShardInspection;

pub(super) struct Seat<'a> {
    pub(super) role: &'a str,
    pub(super) term: u64,
    pub(super) leader: Option<&'a str>,
}

pub(super) fn of(_view: &ShardInspection) -> Option<Seat<'_>> {
    None
}
