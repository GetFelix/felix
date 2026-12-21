- `felixctl data restore-point --check DIR` reads a copy just made and names
  every shard in it that could not be restored to the backup point, or that is
  damaged (#4014).
