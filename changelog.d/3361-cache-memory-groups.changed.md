- A broker without durable storage runs each cache as a memory group, a
  single-voter Raft group over a log kept in memory, in place of the separate
  in-memory cache store (#3361). Puts, reads, conditional writes and TTLs
  answer as before. A value is now deleted when it expires rather than when it
  is next read, and a version is the group's log index plus the time the group
  opened. Counters stay refused and watches unadvertised on such a broker.
- `serving::quic::serve` refuses a broker with a cache log or counters, which
  only the Raft groups it does not start can serve; start them with
  `node::start_standalone_engine` and call `serve_with_shutdown` (#3361). A
  cache or counter operation that reaches a broker running no shard groups is
  refused as fatal rather than retryable.
