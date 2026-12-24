- An MQTT message too large for a Raft shard (about 32 MiB) no longer panics the
  connection's task (#4077). It is refused before anything is written, with
  `PUBACK` 0x83 and reason string `record_too_large`, and the messages sent
  around it are still written.
- A record the shard's leader refuses as too large after an MQTT publish was
  forwarded to it is answered `record_too_large`, not `not_owner` (#4077).
- A publish or cache write too large for one frame between brokers is refused as
  `invalid_request` with `fatal`. It used to be answered as retryable, and no
  retry could succeed (#4077).
- Queued publishes of very small records are no longer joined into a Raft
  proposal that is too large for the shard, which refused all of them (#4077).
