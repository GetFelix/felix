- An atomic commit now counts toward the tenant's publish rate limit and the
  broker's ingress byte budgets, as a conditional publish does (#4000). It costs
  one message, and its bytes are the event's payload plus the keys and values it
  updates. A commit over a limit is refused as `overloaded` with nothing written.
