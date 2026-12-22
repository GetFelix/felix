- `felixctl data inspect segments` checks Raft shards (#4018). It read only the
  record logs of older releases, so it reported every Raft shard as clean and
  empty. It now verifies every frame, finds entries missing between a shard's
  snapshot and its log, and says what an open would do. A directory it cannot
  read is an error with exit status 1, and `inspect records`, which does not
  read Raft logs, says so.
  For an encrypted shard it checks the stored bytes, names the sealed files it
  could not open without the key, and exits 1.
