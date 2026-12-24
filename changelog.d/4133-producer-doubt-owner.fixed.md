- Idempotent producer: a batch could be written twice after another call on the
  same shard was refused and then cancelled (#4133). The producer now settles a
  batch in doubt by itself only when the call that sent it never read the answer,
  including a call cancelled just as the answer arrived. Every client built on
  the Rust producer is affected.
- Idempotent producer: cancelling a re-send of only the first batches of a run
  in doubt no longer makes the producer send the rest, which their caller still
  has to send (#4133).
- The C, C#, Python and TypeScript docs said to send a cancelled batch again,
  which can write it twice (#4133).
