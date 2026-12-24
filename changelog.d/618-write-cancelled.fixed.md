- C ABI: a write whose answer arrives as it is cancelled reports the answer
  (#618). `felix_last_write_was_cancelled` says whether an unknown outcome came
  from a cancel, which decides whether a producer's batch is sent again. In C# it
  is `FelixException.WriteCancelled`.
