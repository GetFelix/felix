- On a Raft shard past the offset-rule marker a head trim takes no offset (#3359). `trim_ok`
  still names the expected offset, and the next record lands there too. A retry of a trim
  that landed finds its floor in force and writes nothing, where it used to be refused with
  `offset_mismatch`. The client guides' trim examples no longer add one to the offset.
