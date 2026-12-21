- The backup runbook copies the files a Raft shard has. It named `.log` and
  `.index` files, which 0.8 does not write, so a backup made by following it
  held no records. It now gives a shell function that copies the whole shard
  directory in a safe order, in `sh`, `bash` or `zsh`, and fails when the copy
  lacks a file a restore needs. The backup test runs that function from the
  page.
- "Restoring beyond quorum loss" gives the ways back that exist: the members'
  own volumes, snapshots of them, or a new group. It sent operators to
  `import-state`, but no command writes the state that route takes.
