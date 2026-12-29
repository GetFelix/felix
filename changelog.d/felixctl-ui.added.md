- `felixctl ui` serves an embedded local web console over the active context's
  broker and control-plane connections. It covers cluster overview, brokers
  with leader-share balance and confirmed drain, shards and live multi-broker
  Raft inspection, placement plans with pause/resume and dry-run-first shard
  moves, subscription queues, SSE stream live tail and publish, bounded history
  and `offset_for_time`, versioned cache compare-and-set, retained SSE cache
  watches, counters, consumer group dead-letter redrive and discard, tenant
  RBAC inspection, control-plane audit logs, and Copy CLI shortcuts, while
  keeping credentials server-side and binding to loopback by default.
