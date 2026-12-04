- Every subscription now ends at its first dropped batch with `subscription_lagged`, which
  names the offset to resume from, and always carries offsets and skip counts (#3397). A
  hand-written client that kept reading past an offset gap, or that expected a subscription
  without offsets, must change. The official clients already work this way.
- In `felix_replication`, `QuorumError` is now `CommitError` and `Credential` is now
  `NodeCredential` (#3415). Only code that depends on the crate directly is affected.
