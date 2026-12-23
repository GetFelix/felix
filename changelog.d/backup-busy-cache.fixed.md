- A live backup of a busy cache can be restored (#4014). Taking a backup point
  holds cache snapshots back for ten minutes, so the copy still reaches below
  the point. The caches' logs grow by what is written in that time, at most
  1 GiB for a shard and 5 GiB for a broker before snapshots resume.
  `felix_broker_raft_backup_holds_ended_total` counts a shard that reached one.
