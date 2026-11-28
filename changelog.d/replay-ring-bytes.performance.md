- The replay ring is bounded by bytes alone, not by 1024 records, so a ring of small records
  holds up to `replay_ring_max_bytes` (64 MiB) of them and a resume or a lagging reader inside it
  reads no disk. Each record counts about 100 bytes on top of its payload and headers. A
  resume copies at most 1 MiB of the ring under its lock and pages the rest from the ring, and
  the ring lookup is a binary search.
- An in-memory resume pages its ring the same way. If the ring lets go of records before they
  are replayed, the subscription ends with `subscription_lagged` without `resume_from`, never a
  silent skip; felix-client reports it as `SubscriptionLost`.
