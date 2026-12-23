- `felixctl raft reform` works on a control plane that runs the Raft metadata
  backend (#4100). Every survey answer that held a probed index was dropped on
  its way to the metadata leader, so each shard was blocked after 30 s and a
  restore from a backup point could not be finished. A control plane on the
  memory backend was not affected.
- A blocked re-form plan names the brokers that did not answer and those that
  answered without `raft_reform_offsets`. Before, a silent broker read as a
  missing feature. A broker whose re-form reports the control plane refuses now
  logs a warning, at most once a minute.
