- A subscriber on a broker that follows a Raft shard no longer loses records when the
  follower catches up (#2946). The follower hands its subscribers everything it applied at
  once, so a lag longer than the queue holds overflowed a `DropNew` queue even for a reader that kept
  up. Delivery from the log now waits for room in a full queue, for at most a second of
  continuously full queues, before it drops as a leader does.
