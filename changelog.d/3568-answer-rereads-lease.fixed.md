- A broker no longer acknowledges a write it claimed under its lease once the
  lease has lapsed by the time the answer goes out (#3568). An owner paused past
  its lease could acknowledge a write after the control plane had already
  placed the shard on a new owner, whose history does not hold it.
  The answer now reads the lease again and reports `leadership_lost` (outcome
  unknown) instead. This covers plain, batched and idempotent publishes,
  conditional publishes and trims, MQTT and Kafka produces, forwarded
  publishes, cache and counter writes (direct and forwarded), and
  consumer-group polls, acks, nacks, dead-letter changes, seeks, deletes and
  claim extensions.
