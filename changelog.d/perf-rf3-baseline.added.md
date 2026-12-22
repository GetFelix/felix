- `scripts/perf/cloud/campaign-rf3.sh` takes `BASELINE_REF` and measures an older release, such as
  v0.6.2, on the same three-broker VMs as the new build, in alternating blocks. Each arm runs its
  own brokers, control plane and load generator on wiped data.
