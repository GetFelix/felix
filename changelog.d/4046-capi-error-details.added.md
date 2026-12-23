- C ABI: `felix_last_broker_error` gives the broker's error code, retry class,
  suggested wait, reason and limit for the last failure (#4046). C# has them as
  `FelixException.Broker`.
- C ABI: `felix_client_flush` writes every publish still queued before a client is
  freed, and ends publishing on it (#4046). C# has it as `FelixClient.FlushAsync`.
  Without it, freeing a client loses the `FELIX_ACK_NONE` records still queued.
- C ABI: `FELIX_CLOSE_FAILED`, `CloseReason.Failed` in C#, tells a subscription
  that failed for good from one that ended (#4046).
