- Moving an in-memory stream's shard off a broker that is still up (a drain, an
  internal label, a region change or an operator move) no longer lets the old and
  new owner both take writes while the old owner's assignment feed catches up
  (#3526). The control plane now releases the shard first: the old owner stops
  taking writes, closes it and reports that on its heartbeat (`released_shards`),
  and only then is the new owner named. A move takes about one heartbeat
  interval longer. A write still unanswered two seconds after the close is refused
  at its answer. The operator move API and `felix_shard_move_steps_total` report
  the release as `owner_released`.
  A broker on an older release never sends that report, so a new control plane
  leaves its drained in-memory shards unavailable until it is marked down: during a
  mixed-version roll, upgrade brokers before the control plane, or stop an older
  broker rather than drain it.
