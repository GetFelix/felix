- A token from `/token/exchange` no longer outlives the IdP token it came from
  (#3600). The access token expires `FELIX_EXCHANGE_TOKEN_TTL_SECONDS` after
  the exchange or at the IdP token's `exp`, whichever is sooner, so a
  five-minute agent token no longer becomes up to 30 days of Felix access. An
  issuer's new `refresh_ttl_seconds` and a token's `felix_refresh_ttl` claim
  can shorten the refresh chain, never lengthen it past
  `FELIX_REFRESH_TOKEN_TTL_SECONDS`; at `0` the exchange issues no refresh
  token and leaves `refresh_token` and `refresh_expires_in` out of the answer.
  A malformed `felix_refresh_ttl` refuses the exchange with `401`. Refreshing
  no longer restarts the TTL of a chain an IdP token started: every
  replacement, and every access token a refresh mints, expires by the time the
  chain's first token did. Chains with no IdP token behind them, such as a
  broker's node credential, still slide, since a broker has nothing to
  re-exchange. Changing an issuer's `refresh_ttl_seconds` needs
  `tenant.manage:cluster:*`, like its other lifetime settings. Setting `refresh_ttl_seconds`
  needs every control plane member at metadata level 59, and below it an
  exchanged chain slides as before. Issuers and tokens
  without the new setting and claim behave as before, apart from the access
  token's cap. `TokenExchangeResponse::refresh_token` and
  `refresh_expires_in` are now `Option`s.
