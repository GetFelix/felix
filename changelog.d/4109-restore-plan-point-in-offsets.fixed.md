- `felixctl raft reform plan --restore-point` plans a shard whose Raft log
  holds entries without exactly one record (#4109). The plan compared the
  base's next index with the backup point, which is an offset. The two differ
  once a leader's first entry, a membership change, a trim or the offset-rule
  marker is in the log, and with batch entries, so on a fleet that finalized
  `raft_snapshot_offsets` every stream shard was blocked with `the base ends
  at offset N, not at the backup point's M`. The plan now reads the offset
  after the base's last entry from the copy's report. A report that does not
  say it blocks the shard with the reason.
