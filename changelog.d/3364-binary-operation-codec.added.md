- `felix-wire` encodes and decodes a binary form of the cache, counter and
  consumer group requests and answers, and has a new error code,
  `stale_identity` (#3364). No client or broker uses either yet, so nothing on
  the wire changes. The layout is in `docs/protocol.md`, "Binary operations".
