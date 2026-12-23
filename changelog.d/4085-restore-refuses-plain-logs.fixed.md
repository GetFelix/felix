- `restore-point` refuses a backup taken on 0.7, or any other log that is not a
  Raft copy, and changes nothing (#4085). Before, it cut the logs, gave the
  directory a new storage id and reported success, and the broker then refused
  to start on it. The error names each directory. 0.8 cannot serve 0.7's data,
  so restore such a backup on 0.7.
