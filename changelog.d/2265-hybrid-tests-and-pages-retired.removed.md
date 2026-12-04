- The hybrid engine's cluster tests and harness setup are gone (#2265). The tests that
  only skipped on Raft or checked a hybrid mechanism are deleted, among them
  `routing/generation_start.rs` and `failures/fenced_caches.rs`, and the rest lose their
  hybrid branches. `ClusterConfig::joint_fence`, `control_plane_engine`,
  `joint_fence_broker_env`, `suite_runs_on_raft` and the skip-on-Raft helpers are
  removed, and `ClusterConfig::upgraded_fleet` is a plain `bool`.
  `FELIX_TEST_SHARD_ENGINE=hybrid` still stops a cluster start. The gate workflows no
  longer take an `engine` input.
- A start no longer scans every shard directory for hybrid data before it removes the
  retired `copy-trust` files. The broker already refuses a root that holds hybrid data,
  in every store, before it opens storage, and a new test drives that refusal through a
  full clustered start (#2265).
