- Deleting a stream no longer closes the Raft group of an older cache with the
  same name (#4003). Before, every broker closed its copy of the cache's group:
  the cache's watches ended, and cache and counter calls failed until the group
  reopened and elected a leader. No data was lost.
