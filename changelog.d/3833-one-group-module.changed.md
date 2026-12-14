- An in-memory stream's consumer groups run on the stream's memory group, the
  same reader a durable stream's Raft group uses (#3833). Their state lives in
  that group's memory, so it no longer survives a broker restart or a move,
  like the stream's records.
