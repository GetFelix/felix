- The Raft log runs over a storage trait with two stores: the record log every group still opens
  on, and a frame store that keeps one batch frame per entry, with its own group commit, vote and
  commit id. The frame store passes openraft's storage suite and the adapter's own tests (#3359).
