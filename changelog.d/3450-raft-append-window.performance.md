- A Raft leader keeps up to three appends in flight to a follower whose answers
  run late, instead of one, so a write that arrives while a slow append is out
  no longer waits for it before it is sent. While answers come on time it
  still sends one at a time, which batches better. A follower hands a leader's
  appends to openraft in the order they were sent, and answers reach openraft
  in send order. The peer budgets for Raft appends grow with the window, an
  append past the leader's budget waits for a free slot, and a full budget on
  either broker no longer marks a healthy follower down or hides one that has
  stopped answering.
  `felix_broker_raft_append_ended_behind_ack_total` counts appends sent again
  because one arrived out of order. Modelled in
  `docs/formal/FelixRaftPipeline.tla`.
