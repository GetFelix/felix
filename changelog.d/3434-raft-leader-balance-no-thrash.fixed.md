- Raft leader balancing no longer moves a leader away and then back on a healthy
  cluster (#3434). A broker gives leaders only down to its share and takes them
  only up to it, for each stream and within one of its share for the totals, and
  every move must lower the spread. Balance settles without handing any leader
  back. Totals now end within one of their share instead of within one of each
  other, and a balance move that would need a broker past its share, such as in
  a zone with no free seat or beside a capped broker, is not made.
