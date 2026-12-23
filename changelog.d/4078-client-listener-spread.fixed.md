- A `Client`, and every language client built on it, now publishes through all
  of a broker's listeners (#4078). It used only the port it was given, so on a
  broker that binds several (`FELIX_QUIC_LISTENERS`, 4 by default from 8 cores)
  one core read all of its traffic. Each publish stream now goes to the listener
  with the fewest, and the client opens one connection per listener as it needs
  them, within `cluster_conn_pool`. A client that does not publish still holds
  one connection per broker, and so does any client of a broker with one
  listener. A listener port the client cannot reach delays one publish by at
  most 250 ms and is then left alone for a minute.
- A publish stream that breaks while its connection stays up no longer keeps
  failing the publishes sent to it. Its queue stayed open after the failure, so
  the client went on using it.
