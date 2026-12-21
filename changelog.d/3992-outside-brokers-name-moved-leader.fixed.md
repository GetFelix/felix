- After a Raft shard's leadership moved to a broker outside its set, the
  brokers left outside the new set, the old leader among them, kept sending
  clients to a voter of the old set (#3992). If that broker was down or cut
  off, a client that entered through one of them could not reach the shard.
  They now read the group's voters again until the new leader is among them,
  and while a move runs they prefer a voter that is up. Those reads back off
  per shard, so one stuck shard no longer slows them for the others, and a
  read that fails is tried again on the same backoff.
