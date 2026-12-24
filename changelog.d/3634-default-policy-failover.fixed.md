- A client with the default reconnect policy waits out a failover (#3634). Its
  five jittered attempts could be over in under a second while a new leader was
  still opening the shard. A call refused with `shard_unavailable`, `not_leader`
  or `draining` is now retried for 30 s under the default policy. The broker
  applied nothing, so no write is repeated. Other failures keep the five
  attempts, and a policy with any field changed works as before. This applies to
  the Python, TypeScript, C# and C clients too when no reconnect option is set.
