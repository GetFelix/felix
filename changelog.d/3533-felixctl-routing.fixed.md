- `felixctl stream create --routing modulo` now sends `modulo` instead of
  dropping the field, so the control plane no longer picks jump hash for it
  (#3533). Without the flag the request carries no routing and the cluster
  default applies.
