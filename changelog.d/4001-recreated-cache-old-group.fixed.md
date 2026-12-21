- On a standalone broker that follows a control plane, a write to a durable cache
  that was deleted and created again no longer goes to the deleted cache once the
  broker has applied the delete (#4001). That write was acknowledged and then
  lost, and a read could return the deleted cache's value. The old cache's Raft
  group now closes with the delete, and an operation that arrives before the new
  group opens is refused as retryable.
