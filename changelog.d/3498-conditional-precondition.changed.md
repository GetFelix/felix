- On a Raft shard, a refused `publish_if`, conditional `commit` or head trim appends nothing and
  consumes no offset (#3498). The leader sends each one to openraft as a write of its own,
  appended only if the log ends right before its expected offset in the term it was admitted at.
  Before, the refusal was stored as a blank entry that took an offset per record and a
  replication round. The refusal is still `offset_mismatch` with the shard's tail, answered once
  the entry the log ended at commits; if the leader loses its term or the deadline passes first,
  it is `shard_unavailable` and nothing was written. The append's blank rule stays behind the
  precondition, and `felix_broker_raft_conditional_backstop_blanks_total` counts any time it
  fires, which should be never.
- `ConditionalWrite::Refused` in `felix-client` now says what is true on every engine: nothing
  was appended, no offset was consumed, and the retry goes at `tail` after reading again (#3535).
