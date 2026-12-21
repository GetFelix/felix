- `FELIX_DURABLE_VERIFY_ALL_ON_OPEN` and `FELIX_DURABLE_MAX_RECORDS_PER_READ`
  act on Raft shards (#4016). With the first, a shard whose log holds a damaged
  record anywhere does not open.
- A broker logs a warning at start for each storage setting that no shard acts
  on: `FELIX_DURABLE_ROLLOVER_THRESHOLD_PERCENT`,
  `FELIX_DURABLE_MAX_OVERSHOOT_PERCENT`, `FELIX_STORAGE_IO_URING` and
  `FELIX_STORAGE_COMPACTION_BYTES_PER_SEC` (#4016).
