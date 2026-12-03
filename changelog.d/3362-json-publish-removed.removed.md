- The JSON `publish` and `publish_batch` messages are gone (#3362). Every publish is a binary
  batch frame. A broker answers a JSON publish with `unsupported`, naming the request type
  and id, and keeps the stream open. `felix_broker_json_publishes_total` goes with it, as do
  the deprecated `Publisher::publish_json` and `Publisher::publish_batch_json` and the
  `felix_wire::text` module. A hand-written client that still sends JSON publishes must
  move to the binary frames.
