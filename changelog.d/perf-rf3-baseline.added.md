- `scripts/perf/cloud/campaign-rf3.sh` and `campaign-final.sh` take `BASELINE_REF` and measure an
  older release, such as v0.6.2, on the same VMs as the new build, in alternating blocks. Each arm
  runs its own brokers, control plane and load generator on wiped data, and its cells are named
  after its version. A smoke check has to pass before anything is measured.
- `PAGE_ONLY=1` limits both campaigns to two trials of each figure on the website.
- Perf cells in which a broker or the control plane restarted, a send failed or a generator did not
  report no longer count, and the summary gives no numbers for them.
- Cloud perf sessions on Azure are deployed with an auto-shutdown time on every VM and are deleted
  or deallocated when provisioning fails. They record their cost in one ledger, and the campaigns
  stop at a spending limit (`MAX_SPEND`) and run one at a time.
- Durable cells of the single-broker perf campaign recreate their stream, because a single 0.8 broker
  cannot lead its shards after a wipe.
