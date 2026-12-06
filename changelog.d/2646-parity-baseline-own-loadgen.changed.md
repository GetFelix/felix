- The Raft parity matrix drives a release baseline with that release's own `felix-loadgen`
  (#2646). A current client refuses a broker that does not advertise the 0.8 baseline, so the
  v0.7.3 side could not run with the current one. Cells its loadgen cannot drive go in
  `BASELINE_NA`. The first run against v0.7.3 is in `scripts/perf/raft-parity/results/`.
