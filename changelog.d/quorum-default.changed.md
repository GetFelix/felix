- **Behaviour change:** a new stream or cache that names no consistency is now
  `Quorum` instead of `Leader`, in the control-plane API and in
  `felixctl stream create` and `felixctl cache create`. A stream create may now
  leave `consistency` out. Only new streams and caches are affected: existing
  ones, and patches that leave consistency out, do not change.
  `--consistency leader` (or `"consistency": "Leader"`) gives the old behaviour.
  `Quorum` protects against losing a broker only with at least 3 copies, and the
  replication factor still defaults to 1. With 2 copies a shard stops taking
  writes while either broker is down, at either level.
- **Behaviour change:** as a result, an acknowledged publish to a new in-memory
  stream (`durable` false) now waits for the write rather than for the publish
  to be queued, and a publisher that outruns an overloaded broker waits instead
  of being refused as overloaded.
- Creating again a stream or cache that is `Leader`, without naming a
  consistency, is now refused as a different configuration (`409`, `felixctl`
  exit status 4). Name `Leader` in the request. This affects scripts that
  re-create caches made before this change.
