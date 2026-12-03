- Every Raft group, stream and cache, now keeps its log in batch-frame segments. Copies, starts,
  restores, re-form surveys, retention, the broker's reads and the simulator all run on the frame
  store. A copy's saved commit is always `raft-committed`, so a directory emptied before a copy
  or an adoption no longer gets a record log's replica state. The control plane's metadata log
  stays a record log (#3359).
- Breaking: Raft shard data written by 0.8.0-preview.2 or older cannot be read. Those releases kept a
  Raft shard's log in record segments. A broker now refuses to open a Raft copy directory that
  holds record segments or a `replica` file, and names the directory, instead of reading it as
  an empty log. There is no in-place upgrade: start on empty data directories (#3359).
