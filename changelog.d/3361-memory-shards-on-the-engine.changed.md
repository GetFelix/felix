- On a cluster that has finalized the new fleet feature `raft_memory_shards`,
  the Raft engine serves in-memory stream shards itself (#3361). A new cluster
  finalizes it at its first registration; an upgraded fleet keeps the old path
  until an operator finalizes it, which ends each in-memory subscription once.
  Each shard's memory group is then the only gate a write passes, and
  subscribers get its records in the group's log order: two publishers racing
  on one in-memory stream no longer reach different subscribers in different
  orders. A write that a move or release interrupts is now answered as outcome
  unknown rather than refused. Conditional publishes, trims, consumer groups,
  Kafka produce and replay stay refused or empty on in-memory streams, and
  nothing is appended for them.
