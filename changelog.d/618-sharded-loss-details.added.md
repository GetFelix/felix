- Rust client: a lost shard of a sharded subscription says what it skips (#618).
  `ShardError::missed` gives the range of removed records, or says that an
  in-memory stream has no offsets to resume from.
- Rust client: `ShardedSubscription::resume_offsets` and
  `Client::subscribe_sharded_from` resume every shard, including one that has
  delivered nothing (#618). `positions` leaves that shard out.
- C ABI: `felix_last_shard_loss`, `felix_sharded_resume_offsets` and
  `felix_client_subscribe_sharded_from` give C the same (#618).
