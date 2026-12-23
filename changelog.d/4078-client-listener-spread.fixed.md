- A `Client`, and every language client built on it, now publishes through all
  of a broker's listeners (#4078). It used only the port it was given, so on a
  broker that binds several (`FELIX_QUIC_LISTENERS`, 4 by default from 8 cores)
  one core read all of its traffic. A stream's shards are now shared out evenly:
  a client publishing to 48 shards puts 12 on each of four listeners. It opens
  one connection per listener as it needs them, within `cluster_conn_pool`. A
  client that does not publish still holds one connection per broker, and so
  does any client of a broker with one listener. Publishes wait at most 250 ms for a listener port the client cannot
  reach, and then use a connection that is up.
  **Check your connection cap:** a client that publishes to many shards or
  streams now holds up to four connections to a broker with four listeners,
  where it held one. They count against the broker's
  `FELIX_MAX_CONNECTIONS_PER_IP` (512 by default), so 128 such clients behind
  one address reach it. Set `cluster_conn_pool` to `1` to keep one connection.
- A plain `Connection` shares out a wide stream's shards the same way. It had a
  connection to every listener, but all of a stream's shards after the first
  four went over one of them.
- With several listeners, the first publish that names a shard of a stream asks
  the broker for the stream's width, which costs one round trip. If the width
  cannot be learned, all of the stream's publishes stay on one publish stream.
- A publish stream that breaks while its connection stays up no longer keeps
  failing the publishes sent to it. Its queue stayed open after the failure, so
  the client went on using it.
