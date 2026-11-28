- `replay_ring_max_bytes_total` (`FELIX_REPLAY_RING_MAX_BYTES_TOTAL`) defaults to 1 GiB instead
  of off, since rings no longer stop at 1024 records. `felix_replay_ring_bytes` now includes the
  fixed per-record cost.
