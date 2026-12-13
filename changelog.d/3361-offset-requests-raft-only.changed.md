- A head trim or state read on an in-memory stream is refused with its
  "needs a durable stream" error at whichever broker gets it (#3361). Before,
  a broker that did not own the shard answered `not_leader` first, and the
  owner then refused it. A conditional publish or commit to a durable shard
  goes only through the shard's Raft group, and a broker with no group for it
  answers from routing: `not_leader` naming the leader, or `shard_unavailable`
  while the group opens.
