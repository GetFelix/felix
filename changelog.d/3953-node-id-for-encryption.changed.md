- A broker with an encryption root key and `FELIX_DURABLE_STORAGE_DIR` now
  refuses to start without `FELIX_NODE_ID`, so it registers as a node (#3953).
  Brokers that encrypt were new in 0.9, and a root key without durable storage
  still needs no node id.
