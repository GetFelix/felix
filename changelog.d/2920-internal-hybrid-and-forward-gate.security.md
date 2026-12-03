- The internal threat model now records what a peer outside the cluster can do
  on the internal port (#2920). Every hybrid replication, fence, seal and
  pre-vote request is refused from any sender without touching a log, and a
  test holds each kind to that. Forwards are not checked against the
  registered brokers, because the owner's list lags registration and a forward
  writes only what the client's own credential allows. The threat model and
  `docs/internal-protocol.md` say what that leaves open.
