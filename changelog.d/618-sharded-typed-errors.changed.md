- A sharded subscription or cache watch that fails to open keeps the error of the
  shard that failed (#618). A trimmed resume offset is now a cursor error in every
  client. It was plain text.
- Rust client: `ShardEvent::ShardLost` has a `ShardError`, which displays as the
  text it was before and can be downcast to its cause (#618). Code that used it as
  a `String` needs `to_string()`.
