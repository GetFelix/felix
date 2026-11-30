- An idle shard costs less per member. The `Periodic` fsync and the retention pass run from
  one deadline heap per runtime instead of a task per log, and an idle log's tick starts no
  task. Each log keeps its own interval, and a slow fsync delays only its own log. The Raft
  membership driver and proposer futures every group keeps shrank from 12.5 KB and 4.6 KB
  to 2.4 KB and 0.6 KB.
