- A conditional publish, commit, head trim or state read on a durable stream
  goes only through the shard's Raft group (#3361). A broker that routing
  names for the shard but that runs no group for it answers
  `shard_unavailable` (not ready) and writes or reads nothing. An in-memory
  stream takes none of these requests. The broker that serves its shard
  refuses them with the "needs a durable stream" error. Any other broker
  answers from routing, with `not_leader` or, while the owner is unknown or
  unreachable, a retryable `shard_unavailable`, so a client that follows
  redirects gets the refusal from the owner. On a standalone broker a refused trim no
  longer opens the stream's memory group.
