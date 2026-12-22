- `scripts/perf/cloud/campaign-rf3.sh` takes `BASELINE_REF` and measures an older release, such as
  v0.6.2, on the same three-broker VMs as the new build, in alternating blocks. Each arm runs its
  own brokers, control plane and load generator on wiped data.
- `scripts/perf/cloud/campaign-final.sh` runs each side of its `BASELINE_REF` arm with that release's
  own load generator and control plane, on wiped data. Its durable cells recreate their stream, because
  a single 0.8 broker cannot lead its shards after a wipe.
- Both perf campaigns stop at a spending limit (`MAX_SPEND`), set an auto-shutdown time on every VM in
  Azure, verify that the VMs are deallocated on every way out, and apply their `az` timeouts.
