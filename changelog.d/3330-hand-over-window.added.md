- Two Raft cluster tests measure the hand-over window: the longest stretch
  with no publish acknowledged across an operator move and a SIGTERM
  hand-over, held under 2 s. They also check the hand-over contract: no
  acknowledged write lost, none stored twice, nothing stored that was neither
  acknowledged nor answered outcome-unknown, no final refusal, and each
  outcome-unknown record stored at most once. A group call on the new leader
  must land without a `ProposalsStalled` refusal (#3330).
- `a_stopping_broker_hands_its_shard_over_under_load` retries retryable
  refusals and counts outcome-unknown answers apart from refusals (#3330).
