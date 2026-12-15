- On a Raft metadata group, a re-form's epoch write now goes through the
  metadata log (#3838). The leader applied it to its own state alone, so
  followers never saw the new epoch, a leader change lost it after the
  broker was told it was written, and a snapshot from that leader carried
  state the log did not have. The write is also refused (409) until every
  member is known to be at the level it needs, and the shard's apply line
  ends `failed`, as the docs already said.
  An epoch write that timed out is tried again by the next request, and a
  retry that finds the epoch written below metadata level 61 reads it as
  written instead of failing the shard.
