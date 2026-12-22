- The shipped alerts work on Raft shards. `FelixRetentionFailing` reads
  `felix_broker_raft_retention_trims_refused_total`; before, it read a counter
  that no 0.8 broker records. `FelixOffloadFailing` is gone, and so are the
  dashboard panels for append throughput and offload, which stayed empty.
