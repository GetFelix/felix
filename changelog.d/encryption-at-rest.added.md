- Encryption at rest, off by default. A broker given
  `FELIX_ENCRYPTION_ROOT_KEY_FILE` reads each tenant's encryption key from the
  control plane and seals that tenant's durable shards with ML-KEM-1024 and
  P-384 key wrapping and AES-256-GCM. Sealing waits for the new
  `encrypted_storage` fleet feature, which a new cluster finalizes at once and
  an upgraded one leaves to the operator, so an upgrade from 0.8 can still be
  rolled back until then. With encryption on, peer connections between
  brokers accept only hybrid post-quantum key exchange. The root key can be
  an OpenBao or Vault transit key instead (`FELIX_ENCRYPTION_TRANSIT_ADDR`),
  reached over hybrid post-quantum TLS.
