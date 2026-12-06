- The retired-variable lists are gone (#3362). A retired `FELIX_*` name, the three control-plane
  baseline switches included (`FELIX_CONTROLPLANE_ACCEPT_BROKER_AUDIENCE`,
  `FELIX_CONTROLPLANE_LEGACY_UNSCOPED_GROUPS`, `FELIX_CONTROLPLANE_DELEGATE_UNBOUND_TOKENS`),
  is now reported like any name nothing reads. `FELIX_SHARD_ENGINE` stays known, and `hybrid` is
  still refused.
- A forward to an owner that refuses the credentialed kind is refused. It is no longer resent on
  a kind with no credential.
- The layout before 0.6 that kept one dead-letter log per group is no longer read, listed or
  deleted with a stream, and a stream's marker no longer carries a `shards` line.
- `Connection::supports_offset_for_time` and `Connection::supports_read` are removed, and
  `offset_for_time`, `read`, `inspect_shard` and `list_subscriptions` no longer check the feature
  first: every 0.8 broker advertises it. A client always sends its `publish_width`.
