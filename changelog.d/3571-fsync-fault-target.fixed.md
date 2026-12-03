- The cluster test `a_retry_after_a_failed_fsync_is_not_trusted` failed now and then
  for no defect (#3571). Its one-off flush fault could land on a Raft mark flush. When a
  mark flush fails, the member stops, its mark log is rewritten from the synced marks,
  and it opens again; the acknowledgements it gives after that are sound. The storage fault file now
  takes `fsync_to=segments|marks` to aim a flush fault, and the test aims its fault at
  segment flushes. A new cluster test fails a mark flush and checks that every
  publish acknowledged before the failure and after the reopen survives a restart.
