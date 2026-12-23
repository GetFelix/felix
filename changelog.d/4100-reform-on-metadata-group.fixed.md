- `felixctl raft reform` works when the control plane keeps its metadata in Raft
  (#4100). In earlier 0.8 previews every shard was reported as blocked. A blocked
  plan names the brokers that did not answer and those that lack
  `raft_reform_offsets`.
