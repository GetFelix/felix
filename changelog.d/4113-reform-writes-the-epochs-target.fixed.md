- After a re-form or a restore from a backup point, brokers whose copies were
  emptied join each shard again (#4113). This needs every control-plane member on
  0.8.0 (metadata level 64).
- `felixctl raft reform apply` checks what it needs before it stops any copy (#4113,
  #4107). A shard it cannot start ends as `failed`, with the reason. Fix the cause
  and apply the same plan again. If a registered broker is gone for good, delete it
  with `DELETE /v1/nodes/{id}`, which works only while no shard names it.
