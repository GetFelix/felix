- The control-plane Raft membership now records which incarnation of a data
  directory speaks for each member (#2911). Each data directory gets a random
  incarnation in `<data dir>/raft-incarnation` on its first start. Every Raft
  RPC names the incarnation it is meant for and its sender's, and a member
  refuses one meant for another incarnation, or sent by an incarnation other
  than the one its membership records (unless the sender names a later claim
  the member has not applied yet). A member that lost its volume claims its
  slot from the leader before it catches up, and answers no leader until that claim commits. So a
  wiped member's old process, if it is still running, can no longer vote or
  acknowledge appends for it, and the operator no longer has to revoke its
  certificate. Existing data directories get an incarnation on their next
  start and record it while voting, once every voter runs this release.
  Upgrade every member before relying on it, and do not downgrade one after:
  once an incarnation is recorded, members refuse Raft requests that name no
  sender. `FELIX_RAFT_TLS_REVOKED` still works and is the control for a stolen key. The membership's node type is now
  `MemberNode` instead of openraft's `BasicNode`.
