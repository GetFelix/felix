- A Raft leader keeps up to three appends in flight to each follower instead of
  one, so a write that arrives while an append is out no longer waits a round
  trip and the follower's fsync before it is sent. Answers still reach openraft
  in send order; an append the follower takes out of order is refused and sent
  again. Modelled in `docs/formal/FelixRaftPipeline.tla`.
