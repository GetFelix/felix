- The Python, Node.js, C and C# clients can subscribe to a bounded range (#1911).
  `subscribe` takes an `end` in Python and Node.js, C adds
  `felix_client_subscribe_range` and C# adds `SubscribeRangeAsync`. The
  subscription delivers every record below `end` and then ends by itself, and
  says it reached its end: `reached_end`, `reachedEnd`,
  `FELIX_CLOSE_REACHED_END` and `CloseReason.ReachedEnd`. The conformance
  catalogue gains `pubsub.range_ends_at_its_end`, which every client must pass.
