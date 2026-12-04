- A flush no longer reports a durable bound on the strength of a sync that passed only because
  another sync of the same file took the kernel's one-time write error (#3578). On a Raft frame
  log, a flush whose caller stopped waiting now keeps its turn until its sync returns, and a
  failed directory sync while a spare segment is built poisons the log before a seal can raise
  the bound. On a record log with background rollover, a flush waits for a running seal's sync
  of the retired segment and its failure to be recorded. Before this, a power cut could lose
  entries acknowledged under `OnCommit`.
