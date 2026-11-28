- Append threads poll for their next append only while a process-wide spin
  slot is free, one per eight cores and none under four cores, and a caller no
  longer polls for its append's result on a runtime worker. On a small machine
  busy logs no longer leave more spinning threads than cores (#3448).
- Raft group threads start at eight cores instead of four, and a new group
  goes to the least busy group thread rather than only the one with the
  fewest groups (#3448).
