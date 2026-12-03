- Every Raft group, stream and cache, now keeps its log in batch-frame segments. Copies, starts,
  restores, re-form surveys, retention, the broker's reads and the simulator all run on the frame
  store. A copy's saved commit is always `raft-committed`, so a directory emptied before a copy
  or an adoption no longer gets a record log's replica state. The control plane's metadata log
  stays a record log (#3359).
