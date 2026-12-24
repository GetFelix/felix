- Go client: when a shard of an in-memory stream moves to another broker, even in
  a planned move, `Subscription.Next` returns an error that matches `ErrDropped`,
  and an `Events` loop ends with it (#618). Records published during the move are
  missed. The subscription is still open: call `Events` again to go on.
