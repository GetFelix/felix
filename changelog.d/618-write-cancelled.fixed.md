- Rust client: when nobody read the answer of a producer batch that ended in
  doubt, because the call or its hand-off was dropped, the producer settles the
  batch itself (#618). It waited for the same batch again, and refused every
  other one for that shard.
- Rust client: a batch that is refused because an earlier one is in doubt no
  longer makes the producer settle that earlier batch by itself (#618). Sending
  the earlier batch again, as documented, then wrote it twice.
- C ABI: a write whose answer arrives as it is cancelled reports the answer
  (#618). `felix_last_write_was_cancelled` says whether an unknown outcome came
  from a cancel, which decides whether a producer's batch is sent again. In C# it
  is `FelixException.WriteCancelled`.
