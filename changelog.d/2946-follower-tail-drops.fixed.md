- A subscriber on a broker that follows a Raft shard no longer loses records when the
  follower catches up (#2946). The follower hands its subscribers everything it applied at
  once, so a lag longer than the queue holds overflowed a `DropNew` queue even for a reader
  that kept up. A subscriber whose queue fills now reads the rest from the log at its own
  pace and rejoins live delivery at the tail, without holding up any other subscriber. It
  ends with `subscription_lagged` only once its queue has had no room for 5 s.
