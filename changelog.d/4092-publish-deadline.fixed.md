- A publish through `Client` ends by `ReconnectPolicy::deadline` (#4092). Asking
  for the stream's width, a batch routed again after `stale_width`, finding and
  connecting to the shard's owner, and reconnecting could each run past it, and
  an attempt could wait 30 s for its answer. A publish that is still waiting for the
  broker's answer at the deadline now fails with an error `outcome_unknown`
  accepts, in every language. Idempotent producers and other calls still check
  the deadline between attempts.
