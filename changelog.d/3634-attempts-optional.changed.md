- `ReconnectPolicy::attempts` is an `Option<usize>` (#3634). `None`, the default,
  is five attempts and the wait for a failover. Write `Some(n)` where you wrote
  `n`: it is exactly `n` attempts, as before. The other clients' options have
  the same types as before.
