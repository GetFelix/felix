- An in-memory stream subscription that has records dropped now ends with a
  new `subscription_dropped` frame, after the events queued before the drop,
  instead of carrying on with a hole nobody is told about. The broker sends it
  only to a client that offers the new extended feature bit
  `FEATURE_SUBSCRIPTION_DROPPED` (`0x400`, not in the 0.8 baseline), and
  felix-client returns it as the new `SubscriptionDropped` error. State that
  has to be exact belongs on a durable stream or a log-backed cache; see
  `docs/state-sync-design.md`.
