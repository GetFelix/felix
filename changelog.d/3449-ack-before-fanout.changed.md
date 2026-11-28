- A publish on a Raft leader is answered before its batch is fanned out, and the next batch
  no longer waits for that fanout either. Ack latency stops growing with the number of
  subscribers. Batches still reach every subscriber in offset order through the stream's
  commit hold, and a reader that starts at the answered offset still gets the record. The
  fanout also yields to the runtime every 64 subscribers (#3449).
