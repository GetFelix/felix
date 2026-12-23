- A Kafka produce whose shard closes just before it is written gets
  `NOT_LEADER_OR_FOLLOWER`, so the producer sends it again to the new leader
  (#4076). The broker answered `INVALID_REQUEST`, which producers do not retry,
  so an ordinary shard move could fail a batch. Nothing of it is written. An
  `acks=all` produce to a `Quorum` stream that committed just before the close is
  now answered as written. It could get `NOT_LEADER_OR_FOLLOWER`, and a producer
  without idempotence then wrote its records twice.
- A Kafka batch that a Raft shard can never take in one write, because it holds
  too many records or too many bytes, gets `MESSAGE_TOO_LARGE` instead of
  `NOT_LEADER_OR_FOLLOWER`, which made the producer retry it until its delivery
  timeout (#4076).
