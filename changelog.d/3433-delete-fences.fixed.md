- Deleting a durable stream, or the namespace or tenant holding it, answers only once a
  majority of every voter set of its Raft groups has stopped its member. Until then the old
  group could acknowledge a publish, including one to a stream created again under the same
  name, and then lose it (#3433). A delete that does not finish within 20 seconds answers
  `503` `deleting`, creating the name answers `503` `deleting` meanwhile, and retrying the
  delete waits on the same fence. Brokers report stopped members on their heartbeats. The
  fence needs metadata level 57.
