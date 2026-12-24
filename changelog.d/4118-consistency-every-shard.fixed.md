- Changing a stream's consistency now reaches every shard a broker holds, and
  shards it opens while the change arrives (#4118). Before, only shard 0
  changed: after a raise to `Quorum` the other shards were still acknowledged
  on the leader's lease until the broker restarted or reopened them.
