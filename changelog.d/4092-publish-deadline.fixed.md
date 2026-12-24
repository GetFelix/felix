- A publish through `Client` ends by `ReconnectPolicy::deadline` (#4092). Asking
  for the stream's width, a batch routed again after `stale_width`, finding and
  connecting to the shard's owner, and reconnecting could each run past it, and
  an attempt could wait 30 s for its answer. A publish that is still waiting for the
  broker's answer at the deadline now fails with an error `outcome_unknown`
  accepts, in every language. One that had not been sent yet says so. A stream
  that opens more slowly than the deadline still opens, and a broker that
  answers nothing for 30 s is still replaced. Idempotent producers and other
  calls still check the deadline between attempts.
- Opening a stream fails after 30 s if the broker does not answer its `Auth`
  (#4092). A publish stream had no such limit, so its publishes could wait for
  good.
