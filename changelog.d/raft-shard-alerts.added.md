- A critical alert, `FelixShardsWithoutMajority`, for durable shards that lost
  the majority of their voters and take no writes. It reads the new
  control-plane gauge `felix_shards_without_majority`. `FelixShardsUnplaceable`
  does not cover these shards, because placement keeps them where they are.
- Warnings for a voter change that does not go through
  (`FelixRaftMembershipStuck`) and for a shard whose voters are not the brokers
  placement names (`FelixRaftShardsOffPlacement`).
