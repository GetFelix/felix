- The backup runbook copies the files a Raft shard has. It named `.log` and
  `.index` files, which 0.8 does not write, so a backup made by following it
  held no records. It now gives a shell function that copies the whole shard
  directory in a safe order and fails when it finds no segments. The backup
  test runs that function from the page.
