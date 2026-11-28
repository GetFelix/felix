- A publish on a Raft leader is answered before its batch is fanned out, and the next batch
  no longer waits for that fanout either. Ack latency stops growing with the number of
  subscribers. Batches still reach every subscriber in offset order through the stream's
  commit hold, and a reader that starts at the answered offset still gets the record. The
  fanout also yields to the runtime every 64 subscribers. A stream's hold of batches still
  going out is capped at 1024 batches or 64 MiB, past which publishers wait, so a slow
  fanout slows publishers instead of growing memory (#3449).
