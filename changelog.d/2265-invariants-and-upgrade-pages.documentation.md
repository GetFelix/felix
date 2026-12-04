- New `docs/invariants.md`: one row per invariant Felix keeps, with the TLA+ property,
  simulator check, history rule and test that hold it, and a list of the gaps (#2265).
- New "Upgrading to 0.8" page. 0.8 starts fresh: there is no upgrade from 0.7, and the
  page says what a 0.7 data directory gets at start. The pages that still described the
  hybrid engine as live are restated for Raft, and "Failover without the control plane"
  is folded into "Control plane HA" (#2265).
