- The scaling and Kubernetes pages now say to wait, before stopping a drained
  broker, until `felix_broker_raft_shards_off_placement` is 0 on every broker.
  The old check looked only at assignments, which name the replacement before
  its copy can vote, so stopping the broker then could leave a shard without a
  majority.
- The shutdown, scaling and shard-move pages describe what 0.8 does: a stopping
  broker does not wait for the followers of a `Leader` stream, `max_shards` does
  not limit replacement copies, and `felixctl shard moves` does not list drains.
