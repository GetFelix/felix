- Format v9 gains the batch frame segment: one frame per Raft entry, holding the entry's index,
  its first offset and its record count, with its own scan, reader, writer and index. Recovery
  keeps or drops a whole batch, never part of one. No log writes it yet (#3359).
