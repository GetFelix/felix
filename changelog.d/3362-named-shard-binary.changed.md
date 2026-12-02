- `publish_on_shard` and `publish_batch_on_shard` now send a binary batch frame that names
  its shard, under the new `EXT_PUBLISH_SHARD` extension bit (#3362), instead of a JSON
  `publish_batch`. The calls keep their signatures in Rust, Python, TypeScript, C and .NET.
  Clients offer the bit on every connection; against a broker that does not answer it, a
  named-shard publish fails without sending anything. `felix_wire::binary::PublishBatch`
  gained a `shard` field, and `encode_publish_batch_bytes_with_headers` a `shard` argument.
