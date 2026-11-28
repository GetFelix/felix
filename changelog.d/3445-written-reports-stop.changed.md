- A Raft leader stops asking its followers for written reports once no `Quorum` write has
  waited on one for 5 s. Before, the first such wait made every later append on the shard
  ask, so followers kept sending a report and syncing their marker per append for good
  (#3445).
