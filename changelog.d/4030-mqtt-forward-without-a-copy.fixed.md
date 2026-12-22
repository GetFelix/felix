- An MQTT publish through a broker that holds no copy of the stream is forwarded
  to the shard's leader again (#4030). The broker looked for its own copy before
  it looked up where the shard is served, and refused the message as an
  unavailable stream when it had none. v0.7.3 forwarded it. In a cluster with
  more brokers than copies, a device could publish only through some of the
  brokers. A broker without a copy now also waits for the next leader during an
  election, and sends a batch of queued messages in one forward, as a follower
  does. When the shard's leader is in a region the broker cannot forward to, the
  message is refused `not_owner` at once, on a follower too, instead of after the
  forward budget.
