- Gap segments are gone. A record log no longer writes or accepts a segment that starts past the
  end of the one before it, and the segment header's `FOLLOWS_GAP` flag and `gap_from` field are
  retired: `flags` must be 0 and the last four header bytes are reserved. A re-formed Raft copy
  keeps its jump in its frame log and `raft-epoch` file instead. `felix-log-tool verify` checks
  for contiguous offsets with no exception (#3359).
