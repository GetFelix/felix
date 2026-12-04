- The Raft simulator checks for stale reads again (#3617). The check had not run since the
  hybrid simulator was removed. Each simulator read now passes the broker's read barrier,
  then reads up to the member's read bound, so the history checker runs with `exact_tails`
  on and reports a read that missed an acknowledged record. A test has a cut-off leader skip
  the barrier and checks that its read is reported as stale.
