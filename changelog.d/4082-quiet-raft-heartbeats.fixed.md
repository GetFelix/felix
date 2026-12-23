- The default log level no longer logs every Raft heartbeat of every shard
  (#4082). A broker with 48 shards wrote about 240 lines a second while idle.
  Leader changes are still logged, and `RUST_LOG` still overrides the default.
