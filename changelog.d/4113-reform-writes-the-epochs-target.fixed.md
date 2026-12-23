- After a Raft restore from a backup point, the emptied brokers rejoin each
  shard as voters (#4113). Every broker reopens under a new copy id, and the
  control plane took only the first into the shard's target: the old group's
  voters no longer kept half of the copies, so the rest were recorded and
  held. The re-form left that target in place, and the new leader was told
  to add copies that no longer exist (`is not on this broker, which holds
  copy ...`), so each shard stayed on its one restored copy. A re-form of a
  three-copy group that lost two copies to a wipe was left one copy short
  the same way. The write that starts a re-formed epoch now also writes the
  epoch's target from the copy ids the brokers hold. This is metadata level
  64: it takes effect once every control-plane member runs this release.
- `felixctl raft reform apply` checks what the epoch write needs before it
  stops a copy (#4113, #4107). It refuses while a control-plane member has
  not answered with its metadata version. A shard that needs a new target
  ends as `failed`, with the reason, while a registered broker has not
  acknowledged the placement incarnation or a control-plane member is below
  metadata level 64. The same plan can be applied again once that is fixed,
  while the control-plane leader still holds it.
