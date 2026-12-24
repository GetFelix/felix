- A client that asks what an ack means is no longer told that a majority holds
  the record on a replicated `Leader` stream. Such a publish is answered from the
  leader's log, so `copies` is now `leader`; only a `Quorum` stream says `quorum`.
  How publishes are acknowledged has not changed (#4120).
