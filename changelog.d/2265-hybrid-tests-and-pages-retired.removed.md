- The hybrid engine's cluster tests and harness setup are gone (#2265). The tests that
  only skipped on Raft or checked a hybrid mechanism are deleted, among them
  `routing/generation_start.rs` and `failures/fenced_caches.rs`, and the rest lose their
  hybrid branches. `ClusterConfig::joint_fence`, `control_plane_engine`,
  `joint_fence_broker_env`, `suite_runs_on_raft` and the skip-on-Raft helpers are
  removed, and `ClusterConfig::upgraded_fleet` is a plain `bool`.
  `FELIX_TEST_SHARD_ENGINE=hybrid` still stops a cluster start. The gate workflows no
  longer take an `engine` input.
