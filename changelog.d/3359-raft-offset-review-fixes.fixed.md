- On a Raft stream past the offset-rule marker, a client read that starts at the oldest
  record is served instead of refused as trimmed. The check used the oldest entry's index
  as an offset, so after a purge a reader starting from the earliest record was sent past
  records the log still held (#3359).
- A duplicate idempotent publish on a Raft stream past the marker waits for its own
  entry to be durable. The wait took the record's offset as an index and could return
  before that entry was synced (#3359).
- The producer table and the cut batches a snapshot carries are counted by each entry's
  base offset past the marker, so an append that mixes a trim with a batch, or a log
  whose indexes run ahead of its offsets, keeps the same table live and after a
  reopen (#3359).
- A purge, an append past the log's end, a snapshot install or an open that has no
  recorded end for an entry past the marker now fails with an error. These were debug
  assertions before, and a release build numbered the entry as one past its index (#3359).
- A reader's committed or durable bound that falls below a Raft log's oldest entry now
  stops at the oldest offset. It used the entry's index as an offset, which past the
  marker could let a reader past records not yet committed (#3359).
- A duplicate publish whose batch a snapshot install reset away answers at once. The
  durable wait looked for an entry past the log's end and failed (#3359).
