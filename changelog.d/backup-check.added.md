- `felixctl data restore-point --check DIR` reads a copy just made and names
  every shard in it that could not be restored to the backup point, or that is
  damaged or missing entries (#4014). `restore-point` makes the same checks
  before it cuts anything. The check holds no key, so it refuses an encrypted
  copy as not checked.
