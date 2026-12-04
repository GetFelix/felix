- On a Raft cluster, each in-memory stream shard a broker serves now runs as a memory
  group, a single-voter Raft group over a log kept in memory, and every write to it goes
  through that group (#3361). The group reads the control-plane lease before it takes a
  write and again before it answers one, and the broker closes it as soon as the control
  plane moves or releases the shard. A shard with no group on the broker takes no writes.
  Nothing changes on the wire.
