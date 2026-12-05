- `publish_on_shard` and `publish_batch_on_shard` now send a binary batch frame that names
  its shard, under the new `EXT_PUBLISH_SHARD` extension bit (#3362), instead of a JSON
  `publish_batch`. The calls keep their signatures in Rust, Python, TypeScript, C and .NET.
  Clients offer the bit on every connection and refuse a broker that does not answer it,
  since every 0.8 broker does. `felix_wire::binary::PublishBatch`
  gained a `shard` field, and `encode_publish_batch_bytes_with_headers` a `shard` argument.
- A v0.8.0-preview.2 client calling `publish_on_shard` against this broker gets `unsupported`,
  since it sends the retired JSON `publish_batch` (#3362). A JSON publish on a uni stream now
  ends the stream, as any other unknown message there does. Upgrade clients and brokers
  together during the preview.
