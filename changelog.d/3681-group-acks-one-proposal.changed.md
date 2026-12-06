- Acks of one consumer group that wait for the group's slot together are written as one
  Raft proposal, so a poll batch's acks no longer queue behind each other and write an
  entry each (#3681). An ack still answers OK only after its entry has applied. The queue
  scenario of `felix-loadgen` also reports the poll and the acks after it separately.
