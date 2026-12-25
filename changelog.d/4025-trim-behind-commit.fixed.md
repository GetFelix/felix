- A head trim refused only because an atomic commit is still in flight can now be
  retried (#4025). It was answered as `stream_has_commits` with `fatal`, as if a
  commit had landed. The code is the same, now with `retry_after` and
  `detail.reason` = `commit_in_flight`. The Rust client, and the Python,
  TypeScript, C and C# clients built on it, send the trim again within their
  retry policy. Once a commit has landed the refusal is still `fatal`.
