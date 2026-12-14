- On a Raft metadata group, a re-form's epoch write now goes through the
  metadata log (#3838). The leader applied it to its own state alone, so
  followers never saw the new epoch, a leader change lost it after the
  broker was told it was written, and a snapshot from that leader carried
  state the log did not have. It also now waits for every member to reach
  the level the write needs, as the docs already said.
