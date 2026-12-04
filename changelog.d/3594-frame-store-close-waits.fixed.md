- Closing a Raft frame log now waits for a write already under way (#3594). Before, a
  purge's segment removal that passed its check before the close could still unlink
  segments after the close returned, so a copy, restore or reopen of that directory could
  find segments missing below its purged id. A write that starts after the close finds
  the log closed.
