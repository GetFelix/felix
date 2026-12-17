- "What Felix Is For" no longer lists state synchronization against the
  delivery semantics as an open question. State that has to be exact runs on
  log-backed caches and durable streams, and an in-memory stream is a feed
  whose drops end the subscription.
