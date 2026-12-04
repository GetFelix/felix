- A consumer-group poll on a Raft shard no longer pays a read-index round
  when its group's tracker is current in the term the leader serves. The
  claim entry the poll writes is bound to that term and answered once
  applied, so it already proves the term, as an ack's entries do. The poll
  still waits for the leader to apply every publish it acknowledged before
  the poll, so it hands those records out as before. A poll that would hand
  nothing out still takes the round before it answers empty (#2756).
