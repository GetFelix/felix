- A Raft frame log keeps a durable mark in `frames.mark` (#3591). A power cut that dropped one
  unsynced page of the newest segment and kept a later one used to stop the next open with
  `FrameChecksum`. Damage past the last sync in the newest segment is now cut as a torn tail.
  Damage before it, or in an older segment, still stops the open. The mark is written after each
  sync returns and moved back, synced, when a truncation cuts below it.
