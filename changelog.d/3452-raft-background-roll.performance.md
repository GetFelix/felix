- A Raft log now rolls its segments in the background (#3452). An inline roll sealed
  the full segment inside openraft's append, so a group stopped heartbeating and
  committing for as long as that fsync took, on every member at once. On a busy disk
  that was a stall of up to a few seconds every few hundred MiB. What an
  acknowledgement waits for is unchanged.
