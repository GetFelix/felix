- `felixctl backup-point` works on a cluster that has an in-memory stream.
  Before, the stream's shards had no broker to vouch for them, so every point
  failed. The command now asks the control plane which streams are in memory,
  leaves their shards out, prints them, and lists them in the manifest under
  `in_memory`. A durable shard that no broker vouches for still fails the
  point.
