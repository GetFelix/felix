- Idempotent producer: a batch could be written twice after another call on the
  same shard was refused and then cancelled (#4133). The producer now settles a
  batch in doubt by itself only when the call that sent it never read the answer,
  including a call cancelled just as the answer arrived. Every client built on
  the Rust producer is affected.
- The C, C#, Python and TypeScript docs said to send a cancelled batch again,
  which can write it twice (#4133).
