- `felixctl raft reform plan --restore-point` starts each shard from the copy that
  ends at the backup point (#4109). In earlier 0.8 previews a stream shard could be
  blocked with `the base ends at offset N, not at the backup point's M`.
