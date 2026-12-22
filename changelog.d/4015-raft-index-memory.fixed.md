- A Raft shard's log no longer keeps the index of every sealed segment in
  memory (#4015). That took about 6 MiB for each retained GiB of small records,
  and a restart loaded all of it again. The indexes now share one cache for the
  whole broker, and `FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS` (1,024 by default)
  bounds it again. All loaded indexes together take at most 1 MiB for each slot.
- A read near the start of a long Raft log no longer opens every segment after
  the one it reads.
