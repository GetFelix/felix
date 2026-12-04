- `EXT_PUBLISH_SHARD` is in the 0.8 broker baseline (#3362). A client refuses an `auth_ok`
  that does not answer it, as it refuses one missing any other baseline bit, and no longer
  checks per stream before a named-shard publish. `felix_wire::broker_missing_baseline`
  takes the `server_flags_ext` word and returns the missing extension bits as a fourth
  element, `felix_wire::BROKER_BASELINE_FLAGS_EXT` names them, and
  `felix_wire::baseline_auth_ok` answers them. A broker or stand-in that builds its own
  `auth_ok` must answer `EXT_PUBLISH_SHARD` to a client that offers it.
- The `explicit_shard.negotiated` conformance scenario is now required (#3362). A client must
  refuse a broker without the named-shard extension, and the protocol suite checks that the
  reference broker answers the whole 0.8 broker baseline, extension word included.
