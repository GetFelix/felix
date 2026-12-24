- A client that names no number of attempts waits out a failover (#3634). The
  five jittered attempts it makes could be over in under a second while a new
  leader was still opening the shard. A call refused with `shard_unavailable`,
  `not_leader` or `draining` is now retried for 30 s, or until the deadline if
  that comes first. The broker applied nothing, so no write is repeated. Other
  failures keep the five attempts, and so does a shard that is `not_assigned`,
  so a misspelled stream name still fails in seconds. The Python, TypeScript, C# and C clients do
  the same when their attempts option is unset.
