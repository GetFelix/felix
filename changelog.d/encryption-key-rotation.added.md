- Key rotation for encryption at rest. Each shard starts a new data key after
  7 days or 256 GiB sealed, and drops a data key once no file names it, so
  deleting data destroys its key. After a tenant key rotation, brokers rewrap
  every shard keyring to the new key at the next control-plane refresh;
  `felix_tenant_keys_keyrings_on_older_keys` counts any still on an older
  key. A root key file rotates with `felix-broker encryption-root generate`
  and `rotate`, which reseals every tenant key under the new root through
  `PUT /v1/tenants/{t}/encryption-keys/{kid}` (metadata level 66), while
  `FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES` lets brokers open keys under
  either root. `rotate --check` confirms no version is left under the old
  root before it is destroyed. Brokers move their kept copy of a deleted
  tenant's keys to the new root themselves, and one they can no longer open
  is logged and left out instead of refusing the start.
  `felix-broker reencrypt` seals a stopped broker's shards again under a
  fresh data key and drops the older ones, for a data key believed exposed.
  `felix_storage_plaintext_segments` counts segments written in the clear
  before a shard's tenant had a key, and `felix-log-tool bench --encrypt`
  measures the sealed record log.
