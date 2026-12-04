- A sync no longer counts as durable when it passed only because another sync of the same file
  or directory took the kernel's one-time write error (#3578). On a Raft frame log, a flush whose
  caller stopped waiting keeps its turn until its sync returns. Once a sync of a log's directory
  fails, every later sync of that directory fails too, so a seal, a vote or a commit id is never
  saved on a rename the failed sync may have dropped. A frame log opened again at the same path
  keeps that failure until the directory is removed or moved aside, or the process restarts. A
  log opened again while the old one still syncs the directory waits for those syncs, and the
  old log's syncs still fail with a failure the reopen cleared. A failed directory sync of a
  cache snapshot now poisons the cache shard's log instead of being retried. On a record log
  with background rollover, a flush waits for a running seal's sync of the retired segment and
  for its failure to be recorded. Before this, a power cut could lose
  entries acknowledged under `OnCommit`, or let a node vote twice in one term.
