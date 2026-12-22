- An idempotent publish to a Raft shard now counts against `pub_inflight_bytes`,
  `pub_conn_inflight_bytes` and `pub_conn_total_inflight_bytes` until it is
  answered, as a plain publish does (#4002). Before, it stopped counting once it
  was proposed, so with slow followers one producer could have far more in memory
  than the budgets allow.
