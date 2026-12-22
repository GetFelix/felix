- The backup runbook copies the files a Raft shard has. It named `.log` and
  `.index` files, which 0.8 does not write, so a backup made by following it
  held no records. It now gives a shell function that copies the whole shard
  directory in a safe order, in `sh`, `bash` or `zsh`, and fails when the copy
  lacks a file a restore needs. The backup test runs that function from the
  page.
- The metadata Raft docs say that 0.8 has no tested recovery once a majority of
  control-plane members have lost their volumes, and what to keep if it happens
  ([#4034](https://github.com/GetFelix/felix/issues/4034)). They
  sent operators to `import-state`, but no command writes the state it takes,
  and to `raft/waive-lost`, which cannot finish without a majority.
