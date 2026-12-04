- A memory group's writes no longer go through openraft (#3482). Once the
  group has formed, the writer's task appends the entries openraft's leader
  would write, at the next indexes, and marks them committed and applied in
  the same step. openraft proposes nothing more for the group, and its log
  refuses openraft's appends, so the two never take the same index. The lease
  is still read when a write is admitted and before it is answered, and a
  group that has begun to close answers nothing. `felix-cluster up` takes
  `--in-memory`, and the performance gate has three in-memory cells,
  `mem-1k-b1`, `mem-1k` and `mem-64k`, which run when named.
