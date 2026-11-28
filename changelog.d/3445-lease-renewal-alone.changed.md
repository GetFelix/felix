- The first write on a Raft leader after a pause, which renews openraft's write lease with a
  heartbeat before it is proposed, no longer holds that heartbeat for the batch window
  behind other groups' heartbeats (#3445).
