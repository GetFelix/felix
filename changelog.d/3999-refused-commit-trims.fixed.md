- An atomic commit that writes nothing no longer stops head trims and Raft
  retention on its shard (#3999). One commit with a wrong `expected_offset`, or
  one the shard's group refused, used to mark the shard as holding a commit, so
  every later trim was refused and the shard kept growing until its state was
  reset or reopened. A commit now blocks trims while its outcome is unknown and
  for good once it lands. If the outcome is never learned, the next trim looks
  for the commit in the log.
