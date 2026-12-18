# felix-keys

Key custody for Felix's encryption at rest: the seam that holds the root key
and wraps and opens the keys directly below it, the local key file and its
public half's file for members that only wrap, and tenant keys sealed under
the root key.
Built into the broker and the control plane; not published.

The key types and the suite 1 hybrid wrap are in
[`felix-suite`](../../protocol/felix-suite), which is Apache-2.0 so the
clients can use the same wrap for end-to-end encryption. This crate
re-exports them. The design is in
[`docs/encryption-at-rest-design.md`](../../../docs/encryption-at-rest-design.md).
