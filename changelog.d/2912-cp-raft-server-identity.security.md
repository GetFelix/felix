- Under control-plane Raft peer mTLS, a member now checks which member answered
  when it dials a peer (#2912). A connection to member `N` completes only if the
  server's certificate names member `N` of this cluster, so a host that takes
  over a member's address with another valid member certificate can no longer
  answer votes, appends or snapshots for it. Each peer gets its own client and
  connection pool. `PeerSecurity::client` is now `PeerSecurity::client_to`, which
  takes the member id.
