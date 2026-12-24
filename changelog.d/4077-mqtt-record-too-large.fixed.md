- An MQTT message too large for a Raft shard (about 32 MiB) no longer panics the
  connection's task (#4077). This needs `FELIX_MQTT_MAX_PACKET_BYTES` raised
  above that size. Nothing is written for it: an MQTT 5 client gets `PUBACK`
  0x83 with reason string `record_too_large`, and the messages sent around it
  are still written. A 3.1.1 connection is closed. A shard's leader that refuses
  a forwarded one as too large is now reported the same way, not as
  `not_owner`.
