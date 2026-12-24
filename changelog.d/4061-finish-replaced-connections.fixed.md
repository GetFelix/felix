- `Client::finish` (`felix_client_flush`, `FlushAsync`) now also flushes
  connections the client has replaced, so it no longer returns success while
  `AckMode::None` publishes are still queued on one (#4061). It fails if one
  that ever sent such a publish cannot be flushed, even long after; the outcome
  of those records is then unknown. Publishing stays ended after a reconnect.
