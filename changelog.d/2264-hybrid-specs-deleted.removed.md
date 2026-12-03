- The hybrid shard engine's TLA+ specs are deleted (#2264): `FelixShard.tla`, which stayed
  only as the base of `FelixShardReads` and `FelixShardSessions`, those two, and
  `FelixShardMoveGiveUp`, with their 24 configurations and registrations in
  `scripts/check_tla.sh`. `FelixRaftReads` and `FelixRaftSessions` hold the same read,
  group commit and delivery properties on Raft. `TLA_COVERAGE` no longer takes operator
  names, which counted expressions in `FelixShard.tla`. `docs/formal/README.md` describes
  only the models that remain.
