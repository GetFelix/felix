- Key rotation for encryption at rest. Each shard starts a new data key after
  7 days or 256 GiB sealed, and drops a data key once no file names it, so
  deleting data destroys its key. After a tenant key rotation, brokers rewrap
  every shard keyring to the new key at the next control-plane refresh;
  `felix_tenant_keys_keyrings_on_older_keys` counts any still on an older
  key. During a root key rotation, `FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES`
  lets brokers open tenant keys sealed under the old root.
