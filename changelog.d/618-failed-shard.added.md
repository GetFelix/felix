- C ABI: `felix_last_error_shard` says which shard kept a sharded subscription or
  cache watch from opening (#618). With `felix_last_cursor_error` it tells a caller
  which of its resume offsets to replace. In Rust, find `FailedShard` with
  `downcast_ref`.
