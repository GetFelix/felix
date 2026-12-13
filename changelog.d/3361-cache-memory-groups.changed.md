- A broker without durable storage runs each cache as a memory group, a
  single-voter Raft group over a log kept in memory, in place of the separate
  in-memory cache store (#3361). Puts, reads, conditional writes and TTLs
  answer as before. A value is now deleted when it expires rather than when it
  is next read, and a version is the group's log index plus the time the group
  opened. Counters stay refused and watches unadvertised on such a broker.
