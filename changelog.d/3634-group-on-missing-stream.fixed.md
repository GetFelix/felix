- A consumer-group request for a stream that does not exist is `not_found` on a
  standalone broker (#3634). It was `shard_unavailable` with reason `not_ready`,
  which a client waits on as for a shard that is failing over.
