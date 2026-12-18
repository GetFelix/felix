# felix-suite

Felix's cryptographic suites, shared by the server and the clients: the
secret key type, the hybrid post-quantum key wrap, key ids and the
wrapped-key encoding (`FLWK`).

Suite 1 wraps a 256-bit key to an ML-KEM-1024 and P-384 key pair, combines
both shared secrets with HKDF-SHA-384 and seals with AES-256-GCM, so opening
a key needs both ML-KEM and P-384 broken. Encryption at rest uses it for a
shard's data keys, and end-to-end encryption for a publisher's data key.
`tests/vectors` pins the suite: a change to the combiner, the context
binding or either encoding fails there.

Custody of a root key (the key file, a KMS) is server-side and lives in
`felix-keys`. The designs are
[`docs/encryption-at-rest-design.md`](../../../docs/encryption-at-rest-design.md)
and
[`docs/end-to-end-encryption-design.md`](../../../docs/end-to-end-encryption-design.md).
