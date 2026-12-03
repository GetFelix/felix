- A refused publish is now counted once in `felix_publish_requests_total`, under
  the reason it was refused (`unroutable`, `not_owner`, `stale_width`, ...),
  instead of also as `error` (#3534). An alert on `result="error"` no longer
  fires on ordinary routing refusals during a leader change or placement.
