- A log of batch-frame segments for Raft, one frame per entry, with append, sync, truncation,
  purge, a restart after a snapshot and recovery. Each entry's base offset is derived from the
  one before it and an append stamped with another is refused. The Raft log does not use it
  yet (#3359).
- Format v9 frames gain a temporary piece kind for a record of a batch the Raft path still
  stores as an entry per record, keeping its place in the batch (#3359).
