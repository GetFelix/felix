//! A view's Raft member, as far as the census needs it.

use felix_wire::ShardInspection;

pub(super) struct Seat<'a> {
    pub(super) role: &'a str,
    pub(super) term: u64,
    pub(super) leader: Option<&'a str>,
}

pub(super) fn of(view: &ShardInspection) -> Option<Seat<'_>> {
    view.raft.as_ref().map(|raft| Seat {
        role: &raft.role,
        term: raft.term,
        leader: raft.leader.as_deref(),
    })
}
