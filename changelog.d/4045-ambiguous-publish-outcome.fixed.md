- An at-least-once publish now reports an unknown outcome when any attempt may
  have been written (#4045). The last attempt's error used to win, so a publish
  whose acknowledgement was lost and whose retries then found no broker read as
  "nothing was applied". This changes the error every client gets in that case:
  `outcome_unknown(&err)` is true in Rust, Python and TypeScript raise
  `OutcomeUnknownError`, C# throws `OutcomeUnknown` and C reports
  `FELIX_STATUS_OUTCOME_UNKNOWN`. A keyed batch reports it per piece, and an
  idempotent producer reports it too, also when the same batch is sent again in a
  later call. A `PublishRefused` can still be downcast in Rust. In Python and
  TypeScript the call reports the unknown outcome and the next call the refusal.
- A publish still waiting for its acknowledgement when `finish` times out now
  reports an unknown outcome, with record headers too (#4045). It read as a lost
  connection, or as a plain error.
- A cache write or counter add that was sent and got no answer now reports an
  unknown outcome, in every client (#4045). It read as a plain error, and an add
  repeated after one counts twice. One that could not be sent is still a
  connection error. One over the broker's frame limit has the broker's
  `limit_exceeded` code, and the next write is not affected.
- A commit or `publish_if` whose request could not be sent is a connection error
  now, not an unknown outcome (#4045).
