- A re-form plan now decides whether to start an epoch at its offset bounds
  from the features each broker lists in its survey answer, not from the
  broker's node record (#3817). A broker rolled back after
  `raft_reform_offsets` was finalized is refused at registration, which
  left its old record and features in place, and it could still answer the
  survey and pad its epoch by index while the others started at the
  recorded offset. An answer without the list counts as lacking the feature.
