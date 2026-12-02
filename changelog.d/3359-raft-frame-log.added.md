- A log of batch-frame segments for Raft, one frame per entry, with append, sync, truncation,
  purge, a restart after a snapshot and recovery. Each entry's base offset is derived from the
  one before it and an append stamped with another is refused. The Raft log does not use it
  yet (#3359).
