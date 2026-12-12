- A Raft leader's floor report now carries the offset after its committed
  entry, and the control plane keeps the highest one beside the shard's
  offset floor (metadata level 60). Re-forms still start from the index
  floor; the offset is what they will read once an entry holds a batch of
  records (#3359).
