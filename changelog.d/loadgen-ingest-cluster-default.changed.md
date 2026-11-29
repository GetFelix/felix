- Breaking: `felix-loadgen --scenario ingest` publishes through the shared cluster client by
  default, so each shard's records go straight to its leader. The old plain per-broker
  connections, whose batches a non-owner forwards, are now `--no-cluster`. `--cluster` is still
  accepted and does nothing.
