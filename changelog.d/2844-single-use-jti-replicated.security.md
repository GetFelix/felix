- A single-use upstream token (an issuer with `single_use_jti`) is now accepted
  at most once across the whole control plane, not once per replica (#2844).
  The exchange records the token's `jti` in the replicated metadata log and
  answers only after that write commits; the first claim to apply wins, so a
  replay sent to another replica, after a restart, or after a leader change is
  refused with `401`. The record survives snapshots. It needs every member at
  metadata level 58; until then such a token is refused with `409`. Records now
  stay until they expire even when the issuer is deleted or stops asking for
  single use. `UpstreamOidcValidator::forget_issuer_jtis` and
  `OidcError::{TokenReplayed, ReplayStoreFull}` are removed, and
  `AuthStore` gains `claim_jti`.
