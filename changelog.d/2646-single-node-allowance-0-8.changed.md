- The release gate judges single-node (RF 1) cells for 0.8.0 against the measured cost of
  the Raft path instead of 0.97 and 1.10 (#2646): throughput above 0.85, batch 1 p50 above
  0.85 turned over, p99 under 1.20, against a v0.7.x baseline only. On one node a Raft
  publish takes about 12-18 us longer at p50 and batched throughput is 11-15% lower than in
  v0.7.3 (GCP, Dec 5 2026). Every other cell keeps its bounds. See docs/release-gate.md,
  "Single node in 0.8.0".
