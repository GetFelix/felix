- C ABI: `felix_last_record_broker_error` says what the broker said of one record
  of a keyed batch (#618). Each shard can refuse for its own reason, and
  `felix_last_broker_error` has only the first.
