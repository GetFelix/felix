- A broker whose disk was full or read-only while it took tenant keys keeps
  every key version in its copy (#4067). Before, a version the control plane no
  longer listed could be missing from the copy after the write failed, and
  shards wrapped to it could not open after a restart.
