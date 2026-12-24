- Go client: publishing with keys and headers, to the shards of many keys at once,
  and on condition of the shard's next offset (#618).
- Go client: `Producer`, whose batches land once however often they are sent, and
  can be handed off without waiting for the broker (#618).
- Go client: token providers, clients that act as another identity, and lease
  tokens (#618).
- Go client: reading a page without a subscription, finding an offset by time,
  trimming, and questions about shards, brokers and subscriptions (#618).
- Go client: `Group.DescribeShard` and `Group.DeleteShard` (#618).
