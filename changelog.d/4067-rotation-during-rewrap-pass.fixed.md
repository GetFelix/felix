- A tenant key rotation that arrived while a broker was rewrapping closed
  shards' keyrings could move the rest of them to the new key before the
  broker's own copy of the keys held it. If that write failed and the broker
  restarted with the control plane unreachable, those shards did not open.
  (#4067)
