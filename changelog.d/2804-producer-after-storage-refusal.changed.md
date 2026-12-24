- An idempotent producer whose batch is refused for want of storage may send a
  different batch next. It used to hold every refused batch until the same one
  was sent again. A batch with an earlier attempt that went unanswered is still
  held (#2804).
