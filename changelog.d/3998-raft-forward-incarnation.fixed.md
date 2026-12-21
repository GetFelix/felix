- A write, read or lease claim that one broker forwards to another no longer
  reaches a stream or cache that was deleted and created again under the same
  name (#3998). On Raft shards the forwarding broker did not say which one it
  meant and the owner did not check, so a broker with stale routes could write
  into the new one. The owner now refuses such a request with nothing written,
  and the client gets `shard_unavailable`, which it retries. This restores the
  v0.6.1 fix (#1324), which the Raft engine had bypassed. During a rolling
  upgrade from a 0.8 preview, a forward to or from a broker still on the preview
  is not checked.
