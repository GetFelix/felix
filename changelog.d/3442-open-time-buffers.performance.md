- Opening a log no longer allocates and zeroes a fresh 64 KiB read window per segment read.
  Each thread keeps one window, and a read ahead stops at the bytes the segment holds, so a
  broker opening many small Raft shards touches far less fresh memory.
