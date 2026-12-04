- In a cluster the Raft engine serves in-memory stream shards itself
  (#3361), whether or not the fleet finalized `raft_memory_shards`, and the
  old in-memory serving path is gone. A broker still reports the feature, so
  a fleet that finalized it admits the broker. A broker upgraded from a 0.8
  preview starts its in-memory shards empty, as any restart does. Each shard's memory group is then the only gate a write passes, and
  subscribers get its records in the group's log order: two publishers racing
  on one in-memory stream no longer reach different subscribers in different
  orders. A write that a move or release interrupts is now answered as outcome
  unknown rather than refused. Conditional publishes, trims, consumer groups,
  Kafka produce and replay stay refused or empty on in-memory streams, and
  nothing is appended for them.
