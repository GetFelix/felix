- `FELIX_START_WITHOUT_CONTROLPLANE` works on a release build again. A broker started from its
  control-plane view only if the view's fleet had finalized `replica_election`, which no release
  broker reports since the hybrid engine was retired, so every such start waited for the control
  plane. The check is gone: a start from the view opens no Raft member until the control plane
  has answered its restore check, and each Raft group elects its own leader (#3420).
- A broker started from its control-plane view opens its Raft members only once it has applied
  a routes answer from the control plane, never on the routes the view seeded, so a stream
  deleted while it was down is not reopened (#3420).
