- The warning about a slow Raft log append now says how long the write itself
  took (`wrote`) and how long the append waited for a thread, a lock or a seal
  (`started_after`). Both always read 0 on a Raft shard, so a slow disk looked
  like a busy thread (#4050).
