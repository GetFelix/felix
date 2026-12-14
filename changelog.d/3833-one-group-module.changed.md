- An in-memory stream's consumer groups run on the stream's memory group, the
  same reader a durable stream's Raft group uses (#3833). Their state lives in
  that group's memory, so a broker restart loses it along with the stream's
  records, as a move of the shard already did.
