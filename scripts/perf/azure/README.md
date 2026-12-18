# Azure release comparison

The release gate's performance A/B (`.github/workflows/gate-perf.yml`) on three Azure
VMs: three brokers on separate machines, the release candidate against a release tag
(v0.7.3 for 0.8.0), with the gate's own cells, rounds and verdict. The driver is
`scripts/perf/raft-parity/azure.sh`. The session harness for the full matrix is in
`scripts/perf/cloud/README.md`.

What runs is the gate's code, not a copy of it:

- The cell table, the cells that run only when named and every input check are the
  workflow's Plan step, run by `scripts/ci/gate-plan.sh`.
- The rounds are `scripts/ci/gate-perf-rounds.sh`: both sides and an A/A copy of the
  baseline in every round, positions alternating, 6, then 12, then 24 rounds for cells
  that stay undecided.
- The verdict is `scripts/ci/gate_perf.py compare --aa --single-node-allowance`.
- The baseline is built from its tag and patched by `scripts/ci/gate-baseline-patch.sh`
  (up flags, in-memory, queue, paced fanout and paced ingest), so its loadgen takes `--rate`.
- Only the trial differs. `scripts/perf/raft-parity/azure-gate-cell.sh` replaces
  `gate-perf-cell.sh`: a control plane on VM 1, a broker on each VM (RF 3) or on VM 2
  (RF 1), and the loadgen on VM `1 + ((round - 1) mod 3)` for RF 3 or VM 3 for RF 1. Both
  sides of a round use the same placement. Fsync is `periodic` at 250 ms on both sides,
  as in the workflow.

With `CELLS` empty the run takes the workflow's default list, from the Plan step: `rf1-1k`,
`rf1-64k`, `rf3-1k` (throughput judged, p99 informational), `rf3-64k`, `rf3-1k-paced`
(100,000 records/s, throughput and p99 judged), `rf1-1k-b1`, `rf1-64k-b1`, `rf3-1k-b1`,
`rf3-64k-b1` and `queue-p100`. A release pass is therefore a full gate pass.
`EXTRA_CELLS=fanout-1k-paced` adds named-only cells to that list. Memory and cache cells
are not run here.

## Commands for the 12/21 run

Needs `az`, `jq`, `python3`, `git` and an ssh key at `~/.ssh/id_ed25519.pub`. Log in
yourself (`az login`); the scripts never switch accounts. Every command that calls `az`
refuses to start without `AZURE_SUBSCRIPTION_ID`, and every `az` call carries it as
`--subscription`, so the default subscription is never used.

```bash
cd <a worktree at release/0.8 with this change merged>
git fetch --tags                       # the baseline is built from the tag v0.7.3
export AZURE_SUBSCRIPTION_ID=<the subscription id to bill>
export MAX_HOURS=14                    # 1-23; the hard limit, counted from provision
export NAME=gate08                     # names the resource group felix-perf-parity-gate08
export PARITY_HOME=/Volumes/External/azure-state   # logs, results and ssh state (any local dir)
A=scripts/perf/raft-parity/azure.sh

$A cost            # the estimate: 3 x Standard_D16ls_v6 is about $2.5/h with disks (about $35 at 14 h)
$A provision       # group, network, three VMs, quota checked first (~10 min)
$A build           # this checkout on VM 3, installed on all three (20-40 min)
$A build-baseline  # v0.7.3, patched, into bin-baseline (20-40 min)
$A gate-smoke      # one round of two cheap cells through the same code (~10 min)
caffeinate -i $A gate                  # the release comparison; the ladder runs up to 24 rounds
$A fetch-results   # verdict.md, results.jsonl and per-trial logs into one archive
$A teardown        # deletes the group, then lists what is left; it must end "no resource ... remains"
```

`$A all` does provision through fetch-results and then tears down, even when a step fails
or the gate fails: results are fetched first, then the group is deleted. A failed provision
deletes its group as well. `KEEP=1` leaves the VMs up.

Settings worth knowing (the full list is at the top of `azure.sh`):

- `CELLS=rf3-1k,rf3-1k-paced` to run fewer cells: any cell the workflow knows and the
  Azure trial supports (RF 1 and RF 3 ingest, fanout, queue). A shorter list is not a
  release pass.
- `ROUNDS=6` (or 12, 24) instead of the ladder; `SECONDS_PER_TRIAL=30` is the default.
- `BASELINE_REF=v0.7.3` is the default; `HEAD_ENV="K=V ..."`, `IN_FLIGHT` and `CLUSTER`
  mean what they mean in the workflow.
- `VM_SIZE`, `LOCATION`, `ZONE`: the defaults are `Standard_D16ls_v6` in `centralus` zone 1.
  The size must be in the price table in `azure.sh` (`vm_price`). Provision checks the
  vCPU quota (48 cores for the default) before creating anything.
- `OPERATOR_CIDR` skips the lookup of your public address for the ssh rule, and
  `SSH_PORT=443` helps on networks that reset outbound port 22.

## Cost and limits

- One resource group, `felix-perf-parity-<NAME>`, tagged `felix-perf=parity-<NAME>`, with
  every resource inside it (VMs, disks, addresses, network). Provision tags whatever `az`
  left untagged.
- Each VM has an auto-shutdown at `MAX_HOURS` after provision (it takes a clock time, so the
  limit is 1 to 23 hours), which deallocates it and stops compute billing. `gate`,
  `gate-smoke`, `run` and `smoke` also stop themselves at that deadline and deallocate the
  VMs, printing that disks and addresses keep billing until `teardown`. `all` then fetches
  results and tears down.
- `teardown` deletes the group, waits until it is gone, then lists groups and resources
  carrying the tag across the subscription. It exits non-zero if anything is left.
- The estimate comes from a table in `azure.sh` (approximate pay-as-you-go list prices);
  no pricing API is called. The default is about $2.5 an hour for the three VMs with
  their disks, and the limit caps a run at about $25.
- Duration, estimated and not measured: a trial is the measured 30 s plus about a minute of
  setup (a fresh control plane, three brokers and a stream), so about 90 s. 10 cells x 3 sides
  is 30 trials, 45 minutes a round. 6 rounds is about 4.5 hours (about $11), 12 rounds about
  9 hours ($23) and a full 24 rounds about 18 hours ($45). Cells that decide early drop out of
  later rounds, so the ladder usually ends sooner. Builds and provisioning take 1 to 1.5
  hours before the gate starts and count against `MAX_HOURS`: use 8 for `ROUNDS=6`, 14 for
  12 rounds, and 23 (the most allowed) for the full ladder, which may still be cut off.

## If something goes wrong

- `azure.sh status` shows whether the group exists and the VMs' power state.
- `azure.sh ssh <1-3> [command]` opens a shell on a VM.
- If the network blocks outbound ssh on every port, `scripts/perf/raft-parity/azure-inside.sh`
  runs the same steps from VM 1 through `az vm run-command` (`launch <job> gate`).
- Run `teardown` after any failure and read its last line; it is the only thing that
  confirms nothing is left billing.
