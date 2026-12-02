- The record-header restart tests close the old broker's logs before opening the directory
  again, so a client connection that outlives the stop no longer makes the reopen fail with
  "locked by another open" (#3514). `docs/durable-storage.md` says that code serving a
  `Broker` itself must call `Broker::shutdown_storage` before reopening its directory.
