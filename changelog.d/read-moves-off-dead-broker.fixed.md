- A shard read (`Client::read`, `subscribe_range`, `offset_for_time`, group
  describe and dead-letter listing) now replaces a connection whose broker no
  longer answers and asks again from one that does. Before, every retry dialled
  the dead broker in use until the call gave up, so losing the first seed
  stalled reads until the client was rebuilt.
