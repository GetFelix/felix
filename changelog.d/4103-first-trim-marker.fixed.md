- A shard's first head trim, or first record with headers, no longer stops its
  Raft group's heartbeats while a marker file is synced, so a leader on a slow
  disk keeps the lead (#4103). The marker is still on disk before the entry.
