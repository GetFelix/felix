# felix-keys

Key types, post-quantum hybrid key wrapping and the custody seam for
Felix's encryption at rest. Built into the broker and the control plane;
not published.

Suite 1 wraps a 256-bit key to an ML-KEM-1024 and P-384 key pair, combines
both shared secrets with HKDF-SHA-384 and seals with AES-256-GCM, so
opening a key needs both ML-KEM and P-384 broken. The design and the
reasons are in
[`docs/encryption-at-rest-design.md`](../../../docs/encryption-at-rest-design.md).
