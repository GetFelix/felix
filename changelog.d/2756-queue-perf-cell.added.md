- The perf gate has consumer-group cells (#2756). `queue-p100` runs by default (`queue-p1` is reported, not gating) and
  `queue-p1` and `queue-p1000` when named. Each drains an RF 3 stream through one group,
  acks every record, and is judged against v0.7.3 on records acked per second (0.97)
  and poll-to-ack p99 (1.10). `felix-loadgen --scenario queue` takes `--poll-batch`,
  `--consumers` and `--shards`, and acks every record it is handed instead of only
  the last one of each batch.
