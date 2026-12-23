- A read of a durable stream while its shard closes no longer returns records
  that may not be committed (#4088). Once the shard's Raft group had closed, a
  Kafka fetch or list offsets on a `Leader` stream could read to the end of the
  log, and a new leader may cut records there. A consumer could see a record that
  then disappeared, or keep a position past the new end. The broker now answers
  `NOT_LEADER_OR_FOLLOWER`, and the consumer goes on at the new leader. A
  consumer-group poll had the same gap, and on a standalone broker so did
  subscriptions, history reads and offset lookups. They get the retryable error a
  closed shard already gave.
