- `felixctl data restore-point --check DIR` reads a copy just made and names
  every shard in it that could not be restored to the backup point, or that is
  damaged (#4014). It holds no key, so it refuses an encrypted copy as not
  checked.
