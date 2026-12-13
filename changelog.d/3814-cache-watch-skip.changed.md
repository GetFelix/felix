- A cache watch change can now say how many offsets the watch passed over and
  why (#3814). `cache_event` gains `skipped_before` and `skipped_reason`, using
  the same reasons as event batches and group records. Both are sent only to a
  client that offered `0x0800` and left out when the count is zero, so other
  clients get the frames they always did. The Rust client exposes
  `CacheChange::skipped_before` and `CacheChange::skip_reason`, the C API adds
  `skipped_before` and `skipped_reason` to `FelixWatchItem`, and the Python,
  Node and .NET bindings expose the same fields. The fields are reserved: the
  broker never passes over a hole in a cache watch today, so the count is 0
  and neither is sent.
