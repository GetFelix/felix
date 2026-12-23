- `restore-point` and `rotate-storage-id` refuse a backup taken on 0.7, or any
  other directory with a log that is not a Raft copy, and change nothing (#4085).
  Before, they gave the directory a new storage id and reported success, and the
  broker then refused to start on it. The error names each shard directory at
  fault. 0.8 cannot serve 0.7's data, so restore such a backup on 0.7.
