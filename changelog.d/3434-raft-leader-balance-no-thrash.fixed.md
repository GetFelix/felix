- Raft leader balancing no longer moves a leader away and then back on a healthy
  cluster (#3434). A broker gives leaders only down to its even share and takes
  them only up to it, for each stream and for the totals, so each leader moves at
  most once as the cluster evens out. A broker below its share in the leader's own
  zone gets the shard through a member in another zone, which keeps every set
  spread across zones.
