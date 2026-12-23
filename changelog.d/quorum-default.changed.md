- **Behaviour change:** a create that names no consistency now gets `Quorum` for
  a durable stream and for a cache, and `Leader` for an in-memory stream
  (`durable` false), in the control-plane API and in `felixctl stream create`
  and `felixctl cache create`. A create that names a level gets that level, and
  a stream create may now leave `consistency` out. A repeated create that names
  none finds the existing stream or cache at whichever level it has. Existing
  streams and caches, and patches that leave consistency out, do not change.
  `--consistency leader` (or `"consistency": "Leader"`) gives the old behaviour.
  `Quorum` protects a stream against losing a broker only with at least 3
  copies, and the replication factor still defaults to 1. A cache write is
  acknowledged once committed at either level.
