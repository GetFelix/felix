- A Raft leader keeps up to three appends in flight to each follower instead of
  one, so a write that arrives while an append is out no longer waits a round
  trip and the follower's fsync before it is sent. A follower hands a leader's
  appends to openraft in the order they were sent, with their fsyncs
  overlapping, and answers reach openraft in send order. The peer budgets for
  Raft appends grow with the window, an append past the leader's budget waits
  for a free slot, and a full budget on either broker no longer marks a
  healthy follower down. `felix_broker_raft_append_ended_behind_ack_total`
  counts appends sent again because one arrived out of order. Modelled in
  `docs/formal/FelixRaftPipeline.tla`.
