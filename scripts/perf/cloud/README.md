# Cloud perf sessions

The automation for `docs/perf-real-network.md`. One *session* is a set of
cloud VMs created for a run and deleted after it: a control plane, Felix
brokers and load generators. The same scripts drive two providers. Pick one
with `CLOUD=azure` or `CLOUD=gcp` in `session.env` (Azure is the default).

| | Azure | Google Cloud |
|---|---|---|
| Unit of a session | one resource group, one Bicep deployment | one network plus every VM labelled `felix-perf=<session>` |
| How the scripts reach a VM | `az vm run-command` over HTTPS | ssh as `felix` through an IAP tunnel; VMs have no external address and reach the internet through Cloud NAT |
| Local NVMe | L-series sizes (`Standard_L*`) | local SSD on any N2 size, or the built-in disks of `-lssd` sizes |
| Cost cap | an auto-shutdown time on every VM, default 8 h; teardown is manual | `--max-run-duration` on every VM: GCP deletes it, default 8 h |
| Teardown | delete the resource group | delete by label, then the network |
| Placement | proximity placement group (tier t1) or three zones (t2) | one zone; compact placement policy for the brokers |

Everything above the provider layer (`session.sh`, `seed.sh`, `cells.sh`,
`run*.sh`, the remote agent) is shared. Azure-only for now: `campaign-rf3.sh`,
`campaign-final.sh` (they deallocate and restart VMs, which a GCP VM with local
SSD cannot do), `compare/` and `nats/`. They refuse to run with `CLOUD=gcp`.

`scripts/perf/azure/` used to hold all of this. It now only points here.

## Google Cloud

### Set up

1. Install the Google Cloud CLI (`brew install --cask google-cloud-sdk`) and
   `jq`.
2. `gcloud auth login`, then `gcloud config set project <project-id>` (or put
   `GCP_PROJECT` in `session.env`).
3. Turn on the APIs: `gcloud services enable compute.googleapis.com iap.googleapis.com`. Without a project owner role, ask for `roles/iap.tunnelResourceAccessor`. The preflight checks IAP and prints this command if it is off.
4. Make sure `~/.ssh/id_ed25519.pub` exists, or set `SSH_KEY_FILE`.
5. Check the quota (below). A new project often allows 12 vCPUs in a region
   and no more.

### Settings

All go in `session.env`. The defaults suit the small run.

| Setting | Default | Meaning |
|---|---|---|
| `CLOUD` | `azure` | `gcp` selects this provider |
| `GCP_PROJECT` | gcloud's current project | project to create everything in |
| `GCP_ZONE` | `us-central1-a` | the one zone every VM goes in |
| `BROKER_VM_SIZE` | `n2-standard-2` | broker machine type. `c4-standard-24-lssd` is the large run |
| `LOADGEN_VM_SIZE` | `n2-standard-4` | generator machine type |
| `CONTROLPLANE_VM_SIZE` | `n2-standard-2` | control plane machine type |
| `BROKER_COUNT`, `LOADGEN_COUNT` | 3, 1 | VMs per role |
| `BROKER_LOCAL_SSDS` | 1 | local SSDs per broker (375 GB each). Ignored for `-lssd` sizes, which come with theirs |
| `PROVISIONING` | `STANDARD` | `SPOT` is cheaper and can be reclaimed mid-run |
| `MAX_RUN_HOURS` | 8 | every VM is deleted by GCP this long after it starts |
| `PLACEMENT` | `compact` | `compact` puts the brokers in one compact placement policy; `none` skips it |
| `GCP_ZONE_FALLBACKS` | `us-central1-b us-central1-f` | zones tried in order when a create fails for lack of capacity. The VMs created in the failed zone are deleted first. The zone used, and the ones tried, are in the inventory and `session.json` |
| `GCP_VCPU_LIMIT` | unset | refuse to start above this many vCPUs, even if the quota read fails |
| `GCP_NETWORK_MTU` | 1460 | MTU of the session network |

Broker data is never on a persistent disk. Local SSDs are attached with
`interface=NVME`. If a broker finds no `/dev/disk/by-id/google-local-nvme-ssd-*`
the provision fails and `session.sh` stops. Before any cell, `run-ab.sh` runs
the same `fio` baseline the v0.6.0 report uses on every broker: sequential
256 KiB writes with an `fdatasync` after each at 1, 4 and 8 jobs, and 4 KiB at
1 job, stored in `<results>/system/`. `fio-baseline.sh` repeats it on a live
session.

`c4-standard-4-lssd` and `-8-lssd` exist in us-central1 (checked with
`gcloud compute machine-types list`). The 4 and 8 vCPU sizes bundle one local
SSD, the 16 vCPU size two. They are the closest match to Azure's L-series
(Titanium SSD). The fallback is `n2-standard-4` with `BROKER_LOCAL_SSDS` 1 or 2.

Local SSD speed scales with the disk count and the VM's vCPU count, not with
capacity. Each 375 GB NVMe disk on N2 is capped well below what the Azure
Lsv4 disks reach per VM, and a small VM gets a smaller share of it. Read the
caps off the Google "Local SSD performance" table for your size, and trust the
`fio` baseline in the results over any table: the durable cells are judged
against it.

The brokers' durable log is one md RAID0 over their local SSDs
(`/dev/disk/by-id/google-local-nvme-ssd-*`), ext4 mounted `noatime`, the same
shape as the Azure sessions. Local SSD data dies with the VM, which is what a
session wants.

### Quota and cost

`session.sh` prints the plan and checks it first. It lists every VM with its
vCPU count, then compares the totals with `gcloud compute regions describe`
(`CPUS`, the machine family such as `N2_CPUS`, `LOCAL_SSD_TOTAL_GB`, and
`PREEMPTIBLE_CPUS` for spot) and refuses to start when any is short. Shared-core `e2` sizes are refused on STANDARD provisioning: the run-time cap needs
the TERMINATE maintenance policy, which e2 does not allow.

Three things stop a session from running up a bill:

- `--max-run-duration` with `--instance-termination-action=DELETE` on every
  VM. If you forget `teardown.sh`, GCP deletes the VMs at `MAX_RUN_HOURS`.
- Every resource carries the label `felix-perf=<session>`, so nothing is hard to
  find: `gcloud compute instances list --filter labels.felix-perf=<session>`.
- `teardown.sh` deletes by that label, then the NAT, router, firewall rules,
  placement policy, subnet and network in dependency order, and lists anything
  still named for the session.

The VMs are deleted at the cap but the network pieces are not, so still run
`teardown.sh`. They cost nothing while idle.

### Dry run

`DRY_RUN=1 ./session.sh` prints the plan and every `gcloud` command it would
run, creating nothing. `DRY_RUN=1 ./teardown.sh` does the same for teardown.
Do this first on a new project or a new `gcloud` version: the flags were
written against the documentation, and a dry run is the cheap way to read them.

### The first run: replicated A/B on separate disks

`session.gcp-rf3.env.example` is the default first session. It has the shape of
the v0.6.0 Azure RF 3 cluster: three brokers (`n2-standard-4`, 4 vCPU, one
local SSD each as the data volume, compact placement, one zone), two
`n2-standard-4` generators and an `n2-standard-2` control plane. That is 22 vCPUs
with no external IPs (outbound through Cloud NAT), inside a 30 vCPU budget. On Azure the brokers
were `Standard_L4as_v4` (4 vCPU, local NVMe) and the generators
`Standard_D4as_v5`. The shapes match, the CPUs, disks, network and kernel
differ, so results are comparable in shape, not in absolute numbers. Set
`AB_GENERATORS=2` to drive each cell from both generators.

`session.gcp-rf3-ab.env.example` is the smaller alternative for 12 vCPUs: three
`n2-standard-2` brokers, each with its own local SSD, one `n2-standard-4`
generator and one `n2-standard-2` control plane. It installs two builds, v0.6.2
(`cf8c400e3`) and a main commit, on the same VMs and runs `run-ab.sh`:

```bash
cp scripts/perf/cloud/session.gcp-rf3.env.example scripts/perf/cloud/session.env
# fill in the project, the main SHA and the IdP secrets
set -a; source scripts/perf/cloud/session.env; set +a
cd scripts/perf/cloud
DRY_RUN=1 ./session.sh                  # read the plan
./session.sh                            # provision, build both refs, seed
./run-ab.sh cf8c400e3 "$AB_LABEL_B"     # alternating rounds, 64 KiB and 1 KiB
./teardown.sh
```

Each round runs, per build and per payload, a *steady* cell (4 publishers, one
acked record in flight each, 60 s) and a *burst* cell (12 publishers, batches of
64, eight in flight, 30 s) on the durable Quorum stream with fsync on every
commit. Odd rounds run build A first and even rounds build B first, so a drift
in the machines does not favour one build. It exists to answer one question:
does the 64 KiB steady p99 regression (#2148) appear when each broker has its
own disk? `summary.md` in the results directory has the p99 per cell.

Changing builds resets the whole cluster: the brokers are stopped and wiped, the
control plane is stopped (its store is in memory, so it comes back empty), and
`reseed.sh` reinstalls the control plane and the brokers from the build under
test (`AB_ACTIVE_REF`). Each side therefore runs one build end to end, never a
control plane from the other side. The run stops at once if the old tenant
survives the reset or the stream does not replicate, instead of skipping every
cell.

What a run records (`session.json` and `system/`): machine types, kernel, CPU
platform, provisioning model, local SSD sizes, the md device and mount options,
NIC MTU, sysctls, RTT between VMs, both build SHAs, and a `fio` baseline of every
broker's disk taken before the cells.

## Provider interface

`lib.sh` loads `provider/<CLOUD>.sh`. Everything the shared scripts need from a
cloud is one of these functions:

| Function | What it does |
|---|---|
| `provider_check` | fail early if the CLI, login or project is missing |
| `provider_default_size <role>` | default machine type for `broker`, `loadgen`, `controlplane` |
| `provider_preflight` | print the plan, refuse to start if the quota is short |
| `provider_create_session` | create the network, firewall and VMs, then set `loadgen_ip`, `loadgen_private_ip`, `cp_ip`, `brokers`, `loadgens` |
| `provider_run_on <vm> <script>` | run a POSIX sh script on the VM as root and print its output |
| `provider_fetch_file <vm> <src> <dst>` | copy a file from a VM |
| `provider_vm_names`, `provider_vm_sizes` | list the session's VMs |
| `provider_set_backstop <hours>` | the provider's own cost cap |
| `provider_teardown` | delete everything the session created |

Commands that create or delete resources go through `cli`, which prints instead
of running when `DRY_RUN=1`. Local NVMe is set up on the VM itself, by
`provider/gcp/cloudinit/broker.yaml` (GCP) or `cloudinit/broker.yaml` (Azure).

Static checks: `bash -n` and `shellcheck` over `*.sh`, `provider/*.sh` and
`remote/*.sh`.

# Azure perf sessions

One *session* = one resource group = one Bicep deployment, created for a run
and deleted after it. The rest of this page describes the Azure provider; the
scripts it names are shared unless marked.

### Secrets: a local `session.env`, never committed

```bash
cp scripts/perf/cloud/session.env.example scripts/perf/cloud/session.env
# edit session.env — fill in the GUIDs and the ONE client secret
set -a; source scripts/perf/cloud/session.env; set +a
```

`session.env` is gitignored (only `session.env.example` is tracked). The
client secret lives there and nowhere else — not in the repo, not in shell
history, not echoed by any script. Everything below reads it from the
environment.

### Orchestration: `az vm run-command`, not SSH

The operator never SSHes into a session. Every operator→VM step — waiting for
cloud-init, seeding, starting brokers, running the matrix, reading RTT — goes
through `az vm run-command invoke`, which rides the Azure control plane over
HTTPS. Two reasons the first live run found the hard way: some operator
networks deep-packet-inspect and reset outbound `:22` to arbitrary cloud IPs
(a fresh Azure VM is not whitelisted the way GitHub is), and Ubuntu 24.04's
socket-activated sshd can fail its first start for want of `/run/sshd`.
run-command sidesteps both and needs no inbound port at all; the VNet-private
control plane is reached by running the seed *on* the loadgen, which is inside
the VNet. The NSG still allows SSH from your address so a human *can* open a
shell to debug, but nothing in the automation depends on it. Scripts shipped to
run-command execute under **dash as root**, so `seed-remote.sh` and the inline
snippets are POSIX sh — no `pipefail`, arrays, or `[[ ]]`.

### Run

```bash
az login                                    # the Azure account; the subscription is named in session.env, never defaulted
# session.env is already sourced (above), so the suite has everything: the
# subscription, the tier/release, and the IdP secrets it mints a token from.
./session.sh                   # provision + seed (~10 min; up to ~60 with BROKER_REFS)
./run.sh                       # the matrix (~2-4 h); results in sessions/<name>-results/
./teardown.sh                  # ALWAYS. ~$1/hour while it exists.
```

(The manual path still works: set `IDP_TOKEN` plus `IDP_JWKS_URL` yourself
and skip the three secrets. The issuer and audience are read off the token.)

No external IdP? Leave `IDP_TENANT_ID` and `IDP_TOKEN` unset (or set
`IDP_MODE=local`) and the seed makes its own. `IDP_MODE` is `entra` when a
tenant or token is configured, `local` otherwise.

In local mode `seed.sh` runs `remote/local-idp.py` on the control plane VM. It
creates an RS256 key, serves the public half as a JWKS on that VM's loopback
(`http://127.0.0.1:8099/jwks.json`, port from `IDP_LOCAL_PORT`) under a
`felix-idp` systemd unit, and signs a 24 h token (`iss=http://felix-perf-idp`,
`aud=felix-perf` unless `IDP_AUDIENCE` is set, `sub=perf-harness`, `iat`,
`exp`, and a `kid` header). The rest of the seed runs unchanged. Loopback
because the control plane refuses a plain-HTTP JWKS on any other host unless
it runs with `FELIX_CONTROLPLANE_OIDC_ALLOW_INSECURE_HTTP`. The key and the
JWKS server live on the control plane and go away with its VM, and a reseed
reuses the key. A control-plane unit test mints a token with this script and
validates it with the control plane's own OIDC validator.

- **Tiers**: `t1` one-zone proximity-placed baseline; `t2` brokers across
  zones 1/2/3 (set `REPLICATION_FACTOR=3` in the environment before
  `session.sh` so the seeded streams replicate). t3 is a second small
  deployment of a loadgen in another region, pointed at a t1 session.
- **Seeded streams**: `perf`, `perf-durable`, `perf-quorum` and
  `perf-durable-quorum` — the two durability settings crossed with the two
  consistency levels, so one seed covers every combination a run wants to
  price. Pass the one you want as `--stream`. `Quorum` only means anything
  above `REPLICATION_FACTOR=1`: a quorum of one is the leader, so on a t1
  session the `-quorum` streams measure the same path as their siblings.
- **IdP**: an Entra **app registration** (no user — a perf harness wants a
  non-interactive credential), used through the **client-credentials** grant.
  `idp-token.sh` turns `IDP_TENANT_ID` + `IDP_CLIENT_ID` + `IDP_CLIENT_SECRET`
  + `IDP_SCOPE` into an access token; the app-only token's `sub`/`oid` is
  the service-principal identity Felix authorizes. `IDP_SCOPE` says what to
  *request* — the Application ID URI or the bare client id, both work — and is
  not the audience the token comes back with: the same credential issues a v1
  token (`aud=api://<client-id>`) or a v2 one (`aud=<client-id>`) depending on
  the app, so `seed-remote.sh` registers the `aud` and `iss` it reads off the
  minted token rather than either being assumed. Registering a requested value
  the token does not carry is a `401 invalid token` on every exchange, and
  bootstrap-initialize is exactly-once, so correcting it afterwards needs the
  control plane's store cleared. Measuring the real exchange is the point, so the
  seed and the exchange-latency scenario both run against this, never demo
  auth.
- **What runs where**: with `BROKER_REFS` set, generator 0 builds each ref
  (resolved to a full SHA) during provisioning and serves the tarballs on
  `:8088` inside the VNet; `seed.sh` installs every build under
  `/opt/felix/<name>/` and links `ACTIVE_REF` (default: the first) as
  `/usr/local/bin/felix-broker`. Without it, brokers and the control plane run
  `RELEASE_URL` or the `RELEASE_TAG` release. Every generator **builds**
  `felix-loadgen` from `LOADGEN_REF` (default `main`) once, before any run.
- **Budget guardrails**: everything is in the one group; `teardown.sh`
  deletes it. On Azure each VM is deployed with an auto-shutdown time,
  `TEARDOWN_AFTER_H` (8) hours ahead, at which Azure deallocates it, and the cost
  goes in a ledger ([Stopping and spending](#the-final-campaign-driver)). The
  first session needs `NEW_BUDGET=1`. The `autoTeardownAfter` tag only marks a
  group left behind; nothing acts on it.
- **Honesty rules**: compare only within a session; keep the machines
  otherwise idle during `run.sh`; every published number cites the
  `session.json` beside it.

### The v0.6.0 campaign: sessions A, B and C

One driver per session runs its whole matrix unattended and writes
`sessions/<name>-results/`. Re-running a driver resumes: finished cells are
kept (`RESUME=0` redoes them). The three sessions are separate resource groups,
each against its region's vCPU quota (A needs about 30, B and C about 22). On
Azure they share one spending limit, so they run one after the other.

```bash
# A: one L8as_v4 NVMe broker, four generators. #557/#559 listener sweep, #547 on NVMe.
SESSION=v060-a LOCATION=eastus2 BROKER_COUNT=1 BROKER_VM_SIZE=Standard_L8as_v4 \
  USE_LOCAL_NVME=true LOADGEN_COUNT=4 LOADGEN0_VM_SIZE=Standard_D8as_v5 SHARDS=48 \
  BROKER_REFS="main 8f1736eb" FP_REFS=main ./session.sh
SESSION=v060-a ./session-a.sh

`CONTROLPLANE_VM_SIZE` (default `Standard_D2as_v5`) moves the control plane to another VM family when the
Dasv5 family quota (20 vCPUs by default) is taken by brokers and generators, e.g. `Standard_D2s_v5`.

# B: three D4as_v5 brokers on Premium SSD. #375 rows, #547 on slow storage, RF=1 for #425.
SESSION=v060-b LOCATION=westus3 BROKER_COUNT=3 LOADGEN_COUNT=2 SHARDS=12 \
  BROKER_REFS="main 8f1736eb" ./session.sh
SESSION=v060-b ./session-b.sh

# C: three brokers in zones 1/2/3, RF=3, generators and control plane in zone 1. #425.
SESSION=v060-c LOCATION=centralus TIER=t2 REPLICATION_FACTOR=3 BROKER_COUNT=3 \
  LOADGEN_COUNT=2 SHARDS=12 BROKER_REFS=main ./session.sh
SESSION=v060-c ./session-c.sh
```

`STEPS` picks parts of a driver (for example `STEPS="smoke sweep"`), `TRIALS`
sets trials per cell (default 3). The header of each driver lists its cells.

Ingest cells run for `CELL_SECS` seconds (default 90), not a record count, so
a 256 B unbatched cell lasts as long as a 4 KiB x 64 one. Every generator in an
ingest cell starts publishing at the same wall-clock time, `START_DELAY_SECS`
(default 45) after launch, so the steady-state window covers the whole run.
The `shapes` step of each driver crosses payload (`SHAPE_PAYLOADS`, 256 1024
4096), batch (`SHAPE_BATCHES`, 1 64) and in-flight acked batches per publisher
(`SHAPE_IN_FLIGHT`, 0 64; 0 is fire-and-forget), `SHAPE_TRIALS` times (default 1).
An acked cell is what a client that waits for its acks gets; on a durable
stream with `FELIX_ACK_ON_COMMIT=1` that is the durable rate.

For read-heavy runs, put `--scenario subscribe` on one generator and `ingest`
on another with the same `--start-at` and `--duration-secs`. The subscribe row
carries only delivered numbers (`delivered_throughput_msg_s`, `gaps`); the
publish rate is the ingest row's `throughput_msg_s`. Pass `--stamp-send-time`
to both for delivery latency, which is only meaningful with the generators'
clocks in sync.

Session C runs its steps twice: under the lease, then after its `lease-free`
step finalizes `generation_start`, `majority_ack` and `lease_free_reads` (cells
tagged `-lf`). Finalizing is one-way, so a re-run of the lease cells needs a
fresh session.

**Session credentials stay current by refresh, not by a long TTL.** Access
tokens live 8 h. `seed.sh` gives every broker its own exchange, written as
`/etc/felix/node.token` and `/etc/felix/node.refresh_token`; the broker
refreshes before expiry and writes the rotated refresh token back, and
`felix-agent restart` renews `node.token` while the broker is stopped.
Refresh tokens rotate and presenting a spent one revokes its whole chain, so
no two holders share one. The generators' client token has its own chain on
generator 0 (`~felix/felix-session/refresh`): each driver refreshes it at
start, a cell again once six hours have passed, and the result is copied to
the other generators. Operator calls such as `finalize_features` use a third
family, also on generator 0 (`admin.token`, `admin.refresh`), so the harness
never spends a refresh token a broker holds.

**Knobs.** Brokers read `/etc/felix/overrides.env` after the regenerated
`broker.env`, so it wins. Every session starts from the calibrated base in
`lib.sh` (`base_overrides`: `FELIX_ACK_ON_COMMIT=1`, `FELIX_STORAGE_IO_URING=1`,
`FELIX_IO_RUNTIME_THREADS=0`, the listener count, periodic fsync); cells add to
it. By hand:

```bash
SESSION=v060-a ./broker-env.sh show
SESSION=v060-a ./broker-env.sh set FELIX_QUIC_LISTENERS=4    # restarts, waits for /ready
SESSION=v060-a ./broker-env.sh reset
```

`EXTRA_BROKER_ENV="K=V ..."` and `EXTRA_LOADGEN_ENV="K=V ..."` apply to every
cell of a driver run; add `RUN_TAG=<tag>` so those cells land beside the
defaults instead of being skipped as done. A sweep is one line:

```bash
SESSION=v060-a ./sweep.sh --name workers --durable \
  FELIX_BROKER_PUB_WORKERS_PER_CONN=2,4,8 client:FELIX_PUB_CONN_POOL=4,8 -- \
  --scenario ingest --stream perf-durable --payload-bytes 4096 --batch 64 \
  --concurrency 16 --duration-secs 90 --keys 48
```

**Any build, hot-swapped.** `deploy-ref.sh` builds a branch, tag or SHA on
generator 0 (15-25 min; it refuses while a load is running there) and installs
it on every broker; `--activate` switches to it, `--fp` builds with frame
pointers. Switching between installed builds is `broker-env.sh activate <label>`.

**Profiles.** `PROFILE=1` (every cell) or `PROFILE_CELLS=<regex>` records
`perf record -F 99 --call-graph fp` and `pidstat -t` on each broker during the cell, and
brings home a per-thread CPU table, the heads of the perf report and the
collapsed stacks (`<broker>.folded.gz`, flamegraph.pl input). Stacks resolve
on a `<ref>-fp` build (`FP_REFS=main` at provision, or `deploy-ref.sh --fp`);
the Rust standard library itself is still built without frame pointers.
Report and fold run with `--no-inline` (resolving inlined frames took over 20
minutes on a broker capture); a 40 s capture reports and folds in seconds.

**What a cell records** (`cells/<name>/`): the broker's running binary (sha256
and git SHA) and full `FELIX_*` environment; counters before and after
(append bytes and records, sync count and duration, group-commit fan-in,
quorum failures, UDP `RcvbufErrors`/`InErrors`, datagrams per listener port);
a 1 Hz sampler's CPU and append-rate summary on every broker and generator,
and each broker's raw 1 Hz series (`<broker>.series.tsv`: append and publish
bytes, bytes per listener port, UDP datagrams and `RcvbufErrors`, process CPU
ticks, the writes, flushes and busy time of the disks under `/data` from
`/proc/diskstats`, and the broker's sums and counts of syncs and of waits for
the Raft log's room, with its unsynced bytes; a metric the build does not export
is `NA`); the instrument's output, with wall-clock `gen.start`/`gen.end` around
it. `summarize.py` writes `cells.csv` and `summary.md`.
**Steady-state broker append MB/s is the throughput number**: the median
one-second rate, summed over brokers, over the window when every generator was
running, less its first and last 10% (10 s at most). Generators do not start together, finish
together or get equal shares, so summing their averages or dividing a
before/after delta by the cell's length both miss by a wide margin; those older
figures stay in the table for comparison, and cells recorded before the series
existed are marked `legacy`. A durable cell whose append counter stayed at zero
while publishes were accepted is not valid. A build with no append counter on
Raft streams (0.8 without #4063, for one) must be named by commit SHA, or a prefix of it,
since that is how cells label builds; a tag name does not match. Set it before
any run that includes such a build, for example
`NO_APPEND_COUNTER_REFS="$BUILD_SHA" ./campaign-final.sh`, or its durable cells
are not valid; results already recorded take it when summarized. Its durable cells then report accepted
publish payload MB/s, labelled `accepted (no append counter)`: not what it
wrote to disk, so compare it only with another build's accepted payload.
The last two columns of the summary are the client (`plain` or
`cluster`) and, per trial, the seconds of the steady window that ran under half of full
speed, the rate that one second in ten exceeds.
With several brokers, a second in which any one of them ran under half its own full speed counts too.
Each cell with such seconds has a table of the disks and waits around them under "Mid-run pauses".
"Rejected cells" counts the cells that are not valid, with the reason, and the earlier tries of
cells that ran again (`cells-invalid/`). A cell whose series did not come home is one of them,
of Felix or NATS.
Reading `/metrics` once a second is safe: a scrape does not hold up the threads that record. The
whole pass costs under 2% of one core, the same on every arm.
Fire-and-forget publishes also make the client's
figure an enqueue rate. Durable cells start from a wiped
`/data/felix` and dropped page cache (`WIPE_DURABLE=1`; off in session C and in `run-ab.sh`, where
a whole-cluster wipe under live replicas is its own experiment). `fio-baseline.sh`
takes the device baseline; the drivers run it first.

### The final campaign driver

`campaign-final.sh` runs the whole final v0.6.0 campaign on one session and
deallocates the VMs when it ends, whatever the outcome:

```bash
SESSION=<name> BUILD_SHA=<40-char main sha> ./campaign-final.sh --dry-run   # cells, hours, cost
SESSION=<name> BUILD_SHA=<sha> nohup ./campaign-final.sh &                  # re-run to resume
```

`--dry-run` makes no `az` or `gcloud` call. These knobs trim a run to what a
release write-up needs (all default to `0`/empty, which is the full plan):

| Knob | Effect |
|---|---|
| `SKIP_GATE=1` | Drop stage 0 (gate against preview.9, old-loadgen cell, profile cell) and skip building preview.9, the frame-pointer build and the old loadgen. A zero trial count does not work: BSD `seq 1 0` prints `1 0`. |
| `SKIP_DF=1` | Drop the shipped-defaults stage (`df`) and its paired `rab` arm. |
| `SKIP_SW=1` | Drop the listener and receive-window sweeps. |
| `SKIP_NATS_LAT=1` | Drop the NATS latency block. |
| `BASELINE_REF=v0.6.2` | A paired baseline arm (the `pair` step): that release's broker and loadgen run alternating with `BUILD_SHA` on the same VMs. See "The baseline arm" below. It needs `SKIP_GATE=1`. The ref is resolved with local `git rev-parse`; a 40-char sha also works. `RELEASE_SHA` sets the same thing directly. |
| `RAB_ONLY_HEADLINE=1` | Keep only the three headline shapes and the latency cells in the paired arm. |
| `SKIP_NATS_TUNE=1` | Drop the NATS stream-count tune; the pairings use `KEYS` (48) streams. |
| `PAGE_ONLY=1` | Replace the plan with two trials of every figure on the website, the v0.6.2 pairs and the NATS pairings. It sets the `SKIP_*` knobs above and takes no trim. |
| `PAGE_CORE=1` | `PAGE_ONLY=1` cut to batch 64 at 256 B and 4 KiB, in memory and durable: two trials of each on both arms, and two of each beside NATS. No latency, batch 1, 64 KiB or fire-and-forget figure is measured. |
| `PAUSE_ONLY=1` | Replace the plan with `PAUSE_TRIALS` (2) of the three durable shapes that have paused mid-run, on `BUILD_SHA` alone. See "Chasing a pause" below. |
| `SMOKE_ONLY=1` | With a baseline: stop after the smoke cells and their check. |

**The baseline arm.** With a baseline, every Felix cell name starts with its version:
`v062-*` ran the baseline and `v080-*` ran `BUILD_SHA`. (Set `NEW_ARM` if `BUILD_SHA` is not
0.8.) The two run in blocks of old, new, new, old. Each arm has its own broker, control plane
and `felix-loadgen`. One load generator for both would be fairer, but none works: a 0.8
broker refuses the v0.6.2 client and a 0.8 client refuses a v0.6.2 broker, with one
broker as with three. Each switch wipes the broker's data, restarts the control plane
empty and seeds again. The checks and `identity.txt` are those of the cluster campaign
([Paired baseline](#paired-baseline)).

**A 0.8 build needs #4080.** Before it, the default client of 0.8 sent everything to one of a
broker's listeners, so the run would measure one core. `session.sh` and both campaigns refuse a
`BUILD_SHA` from 0.8 on whose changelog does not name the fix, before anything is created, and
`session.sh` refuses such a `BROKER_REFS` or `LOADGEN_REF` (default `main`) too. They read this checkout, so `git fetch` the commit
first. Measure the commit that has every fix of the release; the baseline is v0.6.2, and there is
no arm for 0.8 without them.

**The clients differ by arm.** On this single broker the v0.6.2 throughput cells run the load
generator's plain client, a pooled client per publisher, and the 0.8 cells `--cluster`, one client
per generator. Each is what its own release's load generator does without a flag, and the published
0.6 figures came from the plain one. The v0.6.2 docs already recommended the cluster client to
users, but in v0.6.2 it holds one connection to a broker and so uses one of its four listeners.
The latency cells with one publish in flight (`l1-*`) use the `pubsub` scenario, which publishes
through the cluster client in both releases at batch 1. `client_mode` in `meta.env` has the client
each cell uses, and a cell whose generators report the other one is not valid.

**A busy listener spoils a cell.** One core reads each listener, so a cell whose packets all go to
one of four measures that core. An ingest cell is not valid when a broker's busiest listener takes
more than an even share plus 15 points: 40% of four listeners, 65% of two. With 64 pooled
publishers placed at random on four listeners the busiest takes about 31%, and more than 40% in
1 or 2 cells in 100, so the limit passes ordinary bad luck. A cell is not valid either when a
broker bound another number of listeners than the cell asked for, or has no packet count for one of
them. Not judged: cells with one publish in flight, where no listener is near its limit, and cells
kept to one shard. `LISTENER_REPORT_ONLY="v062"` (arms, or `all`) keeps the lopsided cells and marks
them in the summary, `cells.csv`, the tables and the charts. It does not excuse a missing count.

**Durable cells** start on a stream that was just deleted and created again, on a trimmed
disk, with or without a baseline. Before 0.8 they wiped `/data/felix`. That no longer works
with one broker: a 0.8 broker that loses its directory comes back as a new copy and cannot
lead a shard whose only copy was the old one.

**The smoke check.** A run with a baseline first measures two 30-second cells per arm, then
prints `PASS` or `FAIL` for each of these, in the progress log and `smoke-check.txt`:

- Azure holds a shutdown time for every VM, the ledger has this session's prices and stop
  time, and every broker passed the fio gate
- in each arm, the brokers and control plane run its build, its fleet features are on, and
  all generators have the same loadgen, which differs between the arms
- in each arm, the durable cell appended what it took in, unless `NO_APPEND_COUNTER_REFS` names
  the build
- in each arm, no send failed, at most 1% were forwarded, every broker fsynced, and the
  acks came from as many shards as planned (48 on the single broker). That cell gives the
  loadgen no shard count, so it uses the one the broker reports
- in each arm, every broker bound the listeners the plan asks for and counted packets on each, and
  none took more than its limit of that cell

No measured cell starts without `PASS` on every line, and the check runs again on every start.

**The website's figures.** These commands measure one broker with its v0.6.2 pairs and ten
NATS pairings, then the cluster with its v0.6.2 pairs, two trials each. The dry runs give
$25.2 and $16.2, $41.4 together. That includes provisioning, builds, setup, the smoke cells,
disks and the address. Load `session.env` first, and check that `az bicep version` works;
without it `session.sh` stops before creating anything. Run the second session after the
first is torn down. If `BUILD_SHA` has no append counter on Raft streams (0.8 without #4063), also
export `NO_APPEND_COUNTER_REFS=$BUILD_SHA`.

```bash
export MAX_SPEND=45 PAGE_ONLY=1 BASELINE_REF=v0.6.2 BUILD_SHA=<40-char sha>
export SESSION=<single>
NEW_BUDGET=1 LOCATION=centralus BROKER_COUNT=1 BROKER_VM_SIZE=Standard_L8as_v4 USE_LOCAL_NVME=true \
  LOADGEN_COUNT=4 SHARDS=48 BROKER_REFS="$BUILD_SHA $BASELINE_REF" LOADGEN_REF=$BUILD_SHA TEARDOWN_AFTER_H=3 ./session.sh
./campaign-final.sh --dry-run --trim=0
SMOKE_ONLY=1 NO_DEALLOC=1 ./campaign-final.sh --trim=0     # Azure stops the VMs after KEEP_HOURS
nohup ./campaign-final.sh --trim=0 &
./teardown.sh                                              # when it has finished

export SESSION=<cluster>
./campaign-rf3.sh --print-provision                        # the session.sh command; the ledger carries on
./campaign-rf3.sh --dry-run --trim=0
SMOKE_ONLY=1 NO_DEALLOC=1 ./campaign-rf3.sh --trim=0
nohup ./campaign-rf3.sh --trim=0 &
./teardown.sh
```

To stay under $42 the plan leaves out the fire-and-forget cells (the page shows them only
against NATS), the curve at 4 in flight, plain keys, the NATS tune and latency, and on the
cluster the batch-1 shapes and all latency but durable 256 B.

**Chasing a pause.** Some durable cells have run at under half speed for 3 to 10 seconds with
nothing in the broker's log. `PAUSE_ONLY=1` repeats those shapes with the same broker settings and
preparation, on a build with every fix, and records why if one pauses:

```bash
export SESSION=<name> BUILD_SHA=<40-char sha> PAUSE_ONLY=1 MAX_SPEND=<dollars, with what the ledger holds>
LOCATION=centralus BROKER_COUNT=1 BROKER_VM_SIZE=Standard_L8as_v4 USE_LOCAL_NVME=true LOADGEN_COUNT=4 SHARDS=48 \
  BROKER_REFS=$BUILD_SHA LOADGEN_REF=$BUILD_SHA TEARDOWN_AFTER_H=3 ./session.sh
./campaign-final.sh --dry-run
nohup caffeinate -is ./campaign-final.sh &   # macOS: caffeinate keeps this machine awake
./teardown.sh
```

`remote/stall-watch.py` runs beside the broker during each cell. Twice a second it takes every
broker thread in uninterruptible sleep, with its kernel stack, its system call and the file it is
working on, and the same for the volume's journal thread. Once a second it takes each drive's
reads, writes and flushes with their times, the journal's commit times, the I/O pressure, and the
broker's metrics that changed. Before and after the cell it keeps the whole metrics page, the free
space and the segment files. The record comes home as `<broker>.stall.jsonl.gz`, and `summary.md`
sets each pause beside the rest of its cell under "Mid-run pauses":

- the flush time of one or more drives goes up: the drives were slow
- the journal's commit time goes up while the drives' times do not, and threads wait in
  `jbd2_log_wait_commit` or `jbd2_log_wait_for_space`: the file system's journal
- most syncs stay fast and a few are long, with the same thread on the same file throughout: one
  shard held up every publisher

The broker's sync histogram has no buckets, only quantiles over about the last minute, so use the
threads' waits to tell the last case from the first.

Each cell publishes for `CELL_SECS` (300 here, 600 at most), since a cell costs about six minutes
around its load however long that is. The first pause seen came after 312 GB of durable cells, so
`PREWRITE_GB` (350, 0 for none) of plain sequential writes go to the new drives first, with Felix
stopped, and are deleted; the usual trim follows. `summary.md` has each drive's rate for every
second of them under "Pre-write": a pause there is the drives' own. It is not the history of the
run that paused, which was many cells with a trim and syncs each.

The first cell is also the smoke check: the others do not start unless it brought the record home
with readable stacks. The listener rule holds here as in any other run. The record comes home through
blob storage; if that fails, a file over `FETCH_CHUNK_MAX_BYTES` (150,000) stays on the VM, since the
fallback takes 3,000 bytes a call, and the cell is not valid. When the money runs out the campaign stops, and the report covers the cells
that ran. Each cell's `*.fresh.txt` has what the trim before it freed and how long that took.

The campaign starts and repairs the deallocated session, runs the preflight, records
the system facts, then runs a gate (the pinned build against preview.9 on the
headline cells, fail below -3%), the matrix, latency, the NATS pairings and
the sweeps, in that priority order. The dry run trims the plan to fit
`MAX_HOURS` and names what it dropped. Progress is one line per cell in
`sessions/logs/final-campaign.log`; results land in
`sessions/<name>-final-results/`. Brokers and clients run at product defaults
apart from the overrides listed at the top of the script.

**Stopping and spending** (`campaign-lib.sh`, both campaigns):

- Azure holds an auto-shutdown time for every VM and deallocates them then, even if this
  machine is off. `session.sh` puts it in the deployment, `TEARDOWN_AFTER_H` ahead. A
  campaign moves it to `MAX_HOURS` ahead, or to when `MAX_SPEND` ($45) runs out if that is
  sooner. Both read it back from Azure for every expected VM. If one is missing or cannot
  be read, `session.sh` deletes the group and a campaign does not start. The subscription
  needs the `Microsoft.DevTestLab` resource provider registered.
- `~/.local/state/felix-perf/spend.log` (`FELIX_PERF_STATE`) is the ledger: when each session
  started and stopped, and its price with VMs running and with only disks and the address
  left. One `MAX_SPEND` covers every session in it. `session.sh` writes the first line before
  it deploys. A missing or damaged ledger stops everything. `NEW_BUDGET=1 ./session.sh`
  starts one, never over an old one: move that away first. These are list-price estimates,
  not Azure's bill.
- One campaign or `session.sh` runs at a time, and neither starts while another session's VMs
  run. A deallocated session that was not torn down keeps costing about $3 a day. Its cost
  so far is logged at each start and comes out of the same budget.
- `session.sh` refuses a resource group that exists. If it fails or is interrupted before
  every shutdown time is confirmed, it deletes the group; after that it deallocates the
  VMs. `teardown.sh` deletes only a group with the tag this session was given, and waits
  until it is gone.
- Before each cell and NATS block, the campaign stops if that work would pass the time.
- On success, failure or a signal, the VMs in the inventory are deallocated, and the
  campaign exits non-zero unless a listing shows all of them deallocated. A signal during
  a cell is handled when the current remote call returns; a NATS block is stopped at once.
- `NO_DEALLOC=1` keeps the VMs after a clean run for `KEEP_HOURS` (1). A failed run is
  deallocated anyway.
- Every `az` call is bounded: `RUNCMD_TIMEOUT` (900 s, 2700 s for builds) for
  run-command and `AZ_TIMEOUT` (600 s) for the rest.

**Invalid cells** (every driver). A cell counts only if each broker and the control plane was
the same process before and after it, every generator reported, and no send failed. Otherwise
`invalid.txt` says why, the cell is tried again, and the old copy goes to `cells-invalid/`.
`summary.md` and `cells.csv` give no rates for it. The failover cell is exempt. Retried
publishes do not spoil a cell; `cells.csv` has them as `publish_retries`.

**Exact conditions.** Every main-campaign Felix cell runs the durability
profile, set explicitly on the broker: `FELIX_ACK_ON_COMMIT=1` (acked
publishes are answered after the write, broker-wide, whatever the client
offered) and `FELIX_PUB_INGRESS_WAIT=1` (fire-and-forget waits for ingress room
instead of shedding). Also `FELIX_QUIC_LISTENERS=4` (the derived default on 8
cores), `FELIX_DURABLE_FSYNC_MODE=on_commit` (`periodic` in the periodic latency
cells), and from `lib.sh` `FELIX_STORAGE_IO_URING=1`, `FELIX_IO_RUNTIME_THREADS=0`,
24 MiB UDP buffers and `FELIX_MTU_UPPER_BOUND=3872`. Differing from the product
default: `ACK_ON_COMMIT`, `PUB_INGRESS_WAIT`, `STORAGE_IO_URING`. The client
sets only the UDP buffers and the MTU bound. The `defaults-*` cells (stage
`df`) run with ack-on-commit off, ingress wait unset and io_uring off. Each
cell's `ack-proof.txt` records the broker process's applied
`ACK_ON_COMMIT`/`INGRESS_WAIT`/`IO_URING`, the storage sync count during the
cell and `felix_broker_ingress_dropped_total` (the shed count, which needs a
telemetry build); the full environment is in the cell's `before.txt` and the
system facts are in `final/config.txt` and `system/*.facts.txt`.

### RF=3 campaign

`campaign-rf3.sh` is the cluster counterpart of `campaign-final.sh`: same
structure (preflight, facts, resumable cells, a progress log in
`sessions/logs/rf3-campaign.log`, dry run with cost, deallocate with retry and
verify on every exit), against three brokers with replication factor 3.

```bash
SESSION=v060-c4 BUILD_SHA=<40-char main sha> ./campaign-rf3.sh --print-provision   # the session.sh command
SESSION=v060-c4 BUILD_SHA=<sha> ./campaign-rf3.sh --dry-run                        # cells, hours, cost
SESSION=v060-c4 BUILD_SHA=<sha> nohup ./campaign-rf3.sh &                          # re-run to resume
```

**Exact conditions.** Session `v060-c4` in `centralus`, tier `t2`: three
`Standard_L4as_v4` brokers (4 vCPU, 32 GiB, two local NVMe disks in RAID0) in
zones 1, 2 and 3; four `Standard_D4as_v5` generators and a `Standard_D2as_v5`
control plane in zone 1. Every member runs one build, `BUILD_SHA`: `BROKER_REFS`
builds it on generator 0 and installs it on the brokers and the control plane,
`LOADGEN_REF` builds the instrument on every generator, from `LOADGEN_SHA`
(default `BUILD_SHA`; set it to a newer commit for owner-direct ingest and broker-loss reconnects), and the preflight refuses to start unless each member reports its SHA. MTU is 3900 on every
VM, with a don't-fragment ping at 3872 bytes from each generator to each broker
and between the brokers. Unattended upgrades are masked. Streams have 12 shards
(a multiple of three, so each broker leads four) and RF=3, created by
`seed-remote.sh`; the driver recreates a durable stream before each durable cell
and waits for `GET /v1/placement/replication` to show no under-replicated shard
and an even leader spread before any cell measures (#1155). Placement
balances leaders across the whole cluster, not per stream, so leftover streams
can leave the measured stream lopsided; the driver then moves its leaders with
`POST /v1/shard-moves` until brokers differ by at most one (10 minutes at most,
else the cell is skipped), and pauses placement's own moves while cells run.
Placement is resumed before the failover cell and on exit.

Broker settings on every cell: `FELIX_ACK_ON_COMMIT=1`,
`FELIX_PUB_INGRESS_WAIT=1`, `FELIX_DURABLE_FSYNC_MODE=on_commit`,
`FELIX_QUIC_LISTENERS=2` (what an unset value derives on 4 cores), and from
`lib.sh` `FELIX_STORAGE_IO_URING=1`, `FELIX_IO_RUNTIME_THREADS=0`, 24 MiB UDP
buffers and `FELIX_MTU_UPPER_BOUND=3872`. Since #1422 durable streams ack after
commit by default, so `ACK_ON_COMMIT` only changes what in-memory streams do;
`INGRESS_WAIT`, `IO_URING` and `on_commit` differ from the product defaults.
Clients set the UDP buffers and the MTU bound. Node tokens refresh through
`FELIX_NODE_REFRESH_TOKEN_FILE`, and the client token is renewed every six hours.

**Disk gate.** Before the first cell each broker runs the harness's `seq256k-j1`
fio job (256 KiB sequential writes, one job, an fdatasync after each). A broker
must reach 85% of the best of the three and 400 MB/s. The absolute floor is there
because three equally bad hosts pass a relative test. It is not Microsoft's
750 MBps for the L4as_v4 temp disks (two NVMe disks of 480 GB, Lasv4 series page):
that is a direct-I/O, deep-queue peak a queue-depth-1 fdatasync job cannot reach.
The floor comes from the same job on L8as_v4 (four disks): 1197-1416 MB/s on a good
host and 386-562 on the degraded eastus2 hosts (#1406). With two disks a good L4as_v4
is expected near 600-700 MB/s and a degraded one under 300. A broker below the gate
stops the campaign. The measured values are in `system/*.fio.txt`.

**Cells** (2 trials each, A/B pairs interleaved): the Quorum matrix, owner-direct
(`--cluster`: the cluster client publishes straight to each shard's leader, at any batch size); ingest lines also show the loadgen's exact `forwarded_sends` share of `acked_sends` and the brokers' `felix_broker_forwards_total` delta (the measure for fire-and-forget); an owner-direct cell above 5% forwarded logs a WARN, on the
durable and in-memory replicated streams at 256 B and 4 KiB, batch 1 and 64,
acked with 64 in flight, keys spread over every shard (`m`); one-in-flight Quorum
ack and delivery latency, at the product's delivery batching and with it off
(`lat`, `latp`); Quorum cache put and get at 1, 8 and 32 workers (`cache`); the headline
cells again after finalizing `generation_start`, `majority_ack` and
`lease_free_reads`, named `rf3-lf-*` (`lf`, skipped with a log line if the build
lists fewer than the three features); and a failover cell (`fail`). Every cell
records per-broker process cores, append rate and forwarded share in
`balance.txt` and on its progress line.

The forwarding comparison (publish through an entry broker against owner-direct) is
removed: the cluster client is the default, so only owner-direct is measured.
`SKIP_LATP=1`, `SKIP_CACHE=1`, `SKIP_LF=1` and `SKIP_FAIL=1` drop the matching step.
`--dry-run` prints the plan and cost estimate without any `az` call.

**Failover cell.** Acked 4 KiB batch-64 durable load on a fresh `perf-failover`
stream from all four generators (`--cluster`, which reconnects on broker loss) for
150 s. Forty seconds after publishing starts, `kill -9` of broker 1 (with its systemd
restart disabled), restarted 45 s later. `failover.txt` reports the baseline append
rate, the seconds below 10% of it, the seconds to regain 50% after the kill and 90%
after the restart, the dip, and the loss check. Rates are cluster append bytes, which
are three copies of the payload; with one broker down about 67% of baseline is the
best possible.

**Failover loss check.** The brokers' own record, not a subscriber's. Before the cell
and again after recovery the driver runs `felixctl inspect shard perf-failover --json`
from generator 0 (built from the loadgen checkout; the brokers export their generated
certificates with `FELIX_TLS_CERT_EXPORT` and the admin token supplies
`node.view:cluster:*`) and reads each leader's commit mark. For every shard the log
must have grown by at least the generators' `per_shard_acked`. Anything missing (no
acked records, no per-shard counts, an unreachable leader, a commit mark that does not
settle at the tail) gives `INCOMPLETE`, never a clean result. The check assumes one log
offset per record. A retried batch that was appended twice can mask a loss in the same
shard, so read `failover.txt` with the loadgen's `reconnects` and `failed_sends`. The
loadgen JSON field names are mapped in one block at the top of the script.

**Cost.** The dry run prices the plan with Azure retail list prices for
`centralus` (L4as_v4 $0.388/h, D4as_v5 $0.194/h, D2as_v5 $0.0972/h, about $2.04/h
for the session); `PRICE_BROKER`, `PRICE_GEN` and `PRICE_CP` override them (at
$0.33, $0.172 and $0.086 the session is $1.76/h). The plan is trimmed until the estimate (cells, setup, the post-finalize restart
and wait, stream recreations, one reserved full reset) leaves 45 minutes under
`MAX_HOURS` (8); the dry run names what it dropped and prints the slack. Every
`az` call is bounded, and the spend stop and deallocation are those described under
[the final campaign driver](#the-final-campaign-driver).

#### Paired baseline

`BASELINE_REF=v0.6.2` measures that release on the same VMs in the same session,
next to `BUILD_SHA`. Without it only `BUILD_SHA` is measured.

```bash
export SESSION=<name> BUILD_SHA=<sha> BASELINE_REF=v0.6.2 PAGE_ONLY=1 MAX_SPEND=45
./campaign-rf3.sh --print-provision                              # builds both releases while provisioning
./campaign-rf3.sh --dry-run --trim=0
SMOKE_ONLY=1 NO_DEALLOC=1 ./campaign-rf3.sh --trim=0             # Azure stops the VMs after KEEP_HOURS
nohup ./campaign-rf3.sh --trim=0 &                               # the rest
```

`PAGE_ONLY=1` measures the batch-64 shapes and durable 256 B latency, 24 cells with the smoke
cells. Without it, `SKIP_LATP`, `SKIP_CACHE`, `SKIP_LF` and `SKIP_FAIL` still apply, and the
whole matrix and all latency cells are paired. The default `MAX_HOURS` is 11 with a baseline.
The last line of the dry run adds provisioning, builds, disks and the address.

**Order.** The `m` and `lat` cells run on both arms with the same flags, as `v062-rf3-*` and
`v080-rf3-*`. A block is one trial of all of them on one arm, and the blocks run old, new,
new, old, so drift over the session falls on both arms about equally. The smoke cells and
their check come first, as in [the final campaign](#the-final-campaign-driver). The other
steps run on `BUILD_SHA` only.

**Switching arms.** The brokers are wiped and trimmed, the control plane restarts
empty on the arm's build, and the tenant and streams are created again. Before
measuring, all three brokers must be serving, every process must run the arm's build,
the arm's fleet features must be on and every shard fully replicated. A failed switch
is tried once more, then the campaign stops.

**Load generator.** Each arm uses the `felix-loadgen` of its own release
(`BASELINE_LOADGEN_SHA` overrides the baseline's). No build speaks to both: a 0.8
client refuses a broker without the 0.8 baseline, and a 0.8 broker refuses an older
client. The difference between arms therefore includes the client. `loadgen_ref` in
each cell's `meta.env` names the one used.

**Clients.** Both arms run `--cluster`, which publishes to each shard's leader. The v0.6.2 cluster
client holds one connection to a broker, so it really uses one of each broker's two listeners,
where the 0.8 client spreads over both. Its cells stand (`LISTENER_REPORT_ONLY` is `v062`
by default here), and the summary marks each of them. Say so wherever the v0.6.2 cluster figures are
published: they are what that release's client gets, not all its broker could take. The 0.8 arm has
no such exception.

**Fleet features.** A new v0.6.2 cluster turns on nine fleet features at its first
registration, but only if no stream or cache exists yet. This harness creates its
caches first, so it finalizes the same nine itself (`BASELINE_FEATURES`). Without
`majority_ack`, a v0.6.2 Quorum ack also waits for a control-plane report. A 0.8
control plane enables its own set, and the campaign checks a sample of it.

**What a Quorum ack means.**

| Stream | v0.6.2, finalized | 0.8 |
|---|---|---|
| Durable, `on_commit` | The leader and at least one follower have fsynced the record | Any two of the three brokers have fsynced it; the leader may be the one that has not |
| In memory | The shard's leader has written its only copy; nothing is replicated or fsynced | Same |

Both durable acks mean two fsynced copies out of three, so an acked record survives the
loss of any one broker. v0.6.2 always waits for the leader's own fsync and 0.8 does not
have to. State that next to any published comparison.

An in-memory `Quorum` stream is one unreplicated copy in both versions, whatever its
replication factor, so a page must not suggest that it is replicated. In December 2026
`performance.html` says so on the card itself: "An in-memory stream keeps one copy of each
record, on its shard's leader, and the shards are spread over the three brokers." But the
card sits under the heading "Three brokers, three copies" and the status "0.6.0 · three
brokers · replication factor 3", which suggest the opposite. Move the card out of that
section, or limit both lines to durable streams.

**Latency cells** publish without a key, which puts every record on shard 0. In both
arms its leader is moved to broker 0 (`LAT_LEADER`), in the generators' zone;
otherwise placement would decide how far each arm's requests travel.

**Checks on each cell.** `identity.txt` records the build each broker process and the
control plane were running, the load generator, the enabled features, the leaders and
each broker's fsync count. A wrong build, a broker setting missing from the process
environment, or a durable cell that flushed on fewer than two brokers discards the
cell and stops the campaign.

**Resuming.** Run the same command again. `rf3/arms` (`final/arms` for the other campaign) holds both commits, and a resume
with other builds or without the baseline is refused. If the VMs were stopped in
between, a cell whose other half had not run is moved to `cells-unpaired/` and measured
again with it, because the VMs may be on other hosts. The campaign exits non-zero while
any pair is incomplete.

`python3 -m unittest scripts/perf/cloud/test_rf3_baseline.py` and `test_campaign_final.py`
beside it run whole campaigns against a pretend cluster, with no cloud access. The second
covers the timeouts, the spend stop and deallocation in both campaigns, and `test_session.py`
what `session.sh` and `teardown.sh` leave behind when they fail. `test_pauses.py` runs both
samplers against a pretend `/proc` and checks the pause reports.

### What is committed, and what is not

`sessions/<name>-results/` and `sessions/*-findings.md` **are tracked**. They
are the evidence behind every performance figure the docs publish, and a number
whose working lives on one laptop is a number nobody can check.

`sessions/<name>.env` is **not**: it holds the bootstrap token and the
addresses of a live cluster. That is the only thing the ignore rule excludes,
so adding a run's output is just `git add`.

Results are loadgen stdout, a JSONL of `LOADGEN_JSON` rows, and the
`session.json` describing the hardware. No script writes a credential there —
keep it that way, and check before committing a session that used a new script.

### Script modes

Every script meant to be *run* is executable. `lib.sh`, `cells.sh`,
`nats/nats-lib.sh`, `seed-remote.sh`, `remote/felix-agent.sh`,
`nats/remote/nats-agent.sh` and `cloudinit/provision-loadgen.sh` are
deliberately not: the first three are sourced, and the rest are shipped to a
VM (by run-command or cloud-init) and run there.

### NATS comparison on session A's VMs

`nats/` runs NATS JetStream on the same machines as session A, after the
Felix cells, and writes its cells beside them (`cells/nats-*`, `cells/ab-*`),
so one `summarize.py` table holds both. Nothing is provisioned: the broker
VM's `felix-broker` is stopped (not removed) while NATS runs, and started again
at the end.

```bash
SESSION=v060-a ./nats/install.sh                   # nats-server + CLI, TLS, TCP limits
SESSION=v060-a STEPS=sweep ./nats/nats-cells.sh    # NATS's best shape (47 cells)
# The matrix at the best shape the sweep found, e.g.:
SESSION=v060-a STEPS=matrix RUN_TAG=best FAST_WINDOW=256 PUBS_PER_GEN=32 ./nats/nats-cells.sh
SESSION=v060-a FAST_WINDOW=256 ./nats/interleave.sh   # Felix and NATS cells alternated
SESSION=v060-a ./nats/nats-latency.sh             # publish latency, Felix and NATS alternated
SESSION=v060-a ./nats/uninstall.sh                 # stop NATS, wipe /data/nats, Felix back
```

Versions are pinned in `nats/nats-lib.sh` and checked against each release's
`SHA256SUMS`: nats-server 2.15.0 and natscli 0.5.0, the latest stable releases
at the time of writing. Override with `NATS_VERSION`/`NATS_SHA256` and
`NATS_CLI_VERSION`/`NATS_CLI_SHA256`.

**How a NATS cell runs.** Each shape is calibrated once: a
`NATS_CALIB_SECS` (15 s) run on all four generators, its rate read from the
server's counters. Each generator then runs one continuous `nats bench` per
process, sized to 1.5x that rate over `CELL_SECS` + 5 s, starting at the
cell's shared wall-clock start and interrupted with `SIGINT` (`timeout -s
INT`) at its end; `gen.end` is the interrupt time. `nats bench` can only stop
on a message count (its `--duration` needs `--throughput`, a rate cap), and it
prints nothing when interrupted, so throughput comes from the server's
counters over the steady-state window, exactly as Felix's does. A cell whose
count ran out before the end fails, and so does a cell where any VM's NIC MTU
differs from the Felix cells'. A generator above `NATS_GEN_BUSY_MAX` (85%)
CPU reruns the cell with twice the processes per generator, up to
`NATS_MAX_PROCS` (4); still saturated, the cell is flagged
`flag.gen_saturated` in its `meta.env`. Generator CPU sums every `nats`
process.

**What a NATS cell records**, in the layout `cells.sh` uses: `meta.env` (the
shape in felix-loadgen's flag names so the columns line up, messages per
client, processes, the exact `nats bench` command line, the expected MTU,
generator CPU); the server's `before.txt` (version and binary sha256,
`GOMAXPROCS`, cores, `max_payload`, `max_pending`, `write_deadline`, every
line of `nats.conf`, the `GO*` environment, the `/data` mount, kernel
sysctls, NIC MTU, CPU count); each generator's `armed.txt` (its sysctls, MTU
and CPU count); before/after counters, including the TCP counters; the 1 Hz
series from `nats-server`; and each generator's `run.txt`. Felix snapshots
now record `nic.mtu` too.

For NATS, *append* is records appended (the sum of the streams' last
sequence numbers) times the mean stored record size from `/jsz`. It keeps
counting when a memory stream discards; for file streams it equals the growth
of stored bytes. A failed `/jsz` scrape is recorded as `NA`, never 0, and is
left out of the rates. *Ingress* is `/varz` `in_bytes`, protocol included.
The summary's **records/s** and **payload MB/s** divide the steady append
rate by the mean appended record size and multiply by the payload, on both
systems. Compare on those: a NATS record stores 30-40 B of subject and
metadata beside the payload, and Felix's has its own header.

**Cells.** The `matrix` crosses durability mode (`always`, `memory`,
`default`), payload (4096, 256 B) and stream count (12 and 48, the key counts
of session A's listener-sweep and shape cells, and 64, one stream per
publisher, as a NATS-only extra), 3 trials each. Each system is quoted at its
best stream or key count.

| Felix cell in session A | NATS cell | What matches |
|---|---|---|
| `a-shape-dur-p*-b1-f64` (acked, on_commit) | `nats-js-fast-always-p*-f1-w64-*` (lead) | a sliding window of 64 single-record publishes per publisher, each acked after fsync |
| same | `nats-js-async-always-p*-w64-*` (secondary) | 64 publishes, then a wait for all 64 acks (stop-and-wait) |
| `a-shape-dur-p*-b64-f64` | `nats-js-fast-always-p*-f64-w64-*` | 64 records per ack, 64 acks outstanding |
| `a-shape-inmem-*-f64` | `nats-js-fast-memory-*` | acked publish into an in-memory stream |
| Felix periodic fsync (`base_overrides`; no session A cell) | `nats-js-fast-default-*` | page cache, fsynced later (NATS: every 2 min) |
| `l557-l4-io0-inmem`, `a-shape-inmem-p4096-b64-f0` | `nats-core-p4096-*` | no ack; core publish to subjects without subscribers |

`always` is `jetstream { sync_interval: always }`, the pair for
`FELIX_DURABLE_FSYNC_MODE=on_commit` with `FELIX_ACK_ON_COMMIT=1`. `default`
leaves `sync_interval` unset: two minutes in 2.15 (`defaultSyncInterval` in
`server/filestore.go`).

The `sweep` runs stream count x fast-batch window (12/24/48/64 x
16/64/256/1024/4000) in `always` mode, then one knob at a time in `always` and
`default`: publishers per generator, fast-batch flow, async window, sync
publish and `GOGC`. `interleave.sh` alternates a Felix best-profile cell and
its NATS pair, `AB_TRIALS` (4, must be even) times: Felix first on odd
trials, NATS first on even ones (AB BA AB BA), so drive wear and time of day
fall on both alike and neither system always runs first.

#### Fairness

The comparison is only worth publishing if NATS gets the same machine and its
own best configuration. Where something could not be matched, it is
disclosed below rather than chosen.

Matched:

- **Hardware.** The same broker VM (Standard_L8as_v4, 8 vCPU) and the same
  `/data` NVMe RAID0; the same four D4as_v5 generators in the same VNet. The
  Felix broker is stopped during NATS cells and NATS during Felix cells.
- **Starting state.** Every NATS cell starts on an empty `/data/nats`, with
  `fstrim /data` and the page cache dropped. Felix durable cells wipe
  `/data/felix` and drop the cache but do not trim (under `campaign-final.sh` they
  recreate the stream and do trim); the cells in
  `interleave.sh` trim before both systems, so quote those when the drives'
  state could matter.
- **Load.** 4 generators x `PUBS_PER_GEN` (16) publishers, the payload sizes
  Felix used, all generators starting at one wall-clock time, publishing for
  `CELL_SECS` (90 s), 3 trials, rate taken by the same steady-state rule.
- **Spread.** Stream count is a matrix dimension matched to Felix's key count
  (12, 48), plus 64. Under `sync_interval: always` an R1 file stream fsyncs
  each write under its own lock, so NATS's durable throughput grows with
  streams; it is quoted at its best count, as Felix is at its best.
- **Durability pairs and replication.** R1 streams for Felix's RF=1;
  `always` for OnCommit, `memory` for in-memory, `default` for periodic. Both
  systems ack an `always`/OnCommit publish only after its fsync.
- **Memory streams.** Felix's in-memory stream keeps the newest 1024 records
  per shard (`DEFAULT_LOG_CAPACITY`, no env override) and drops the oldest.
  NATS memory streams keep the same total, `1024 x SHARDS` records split
  over the streams (`--max-msgs`, `--discard old`), so both drop the oldest at
  the same depth. `GOMEMLIMIT` is set to 85% of RAM so the Go runtime has a
  memory target.
- **Encryption.** NATS clients connect over TLS (P-256 server certificate),
  as Felix clients do over QUIC.
- **Kernel and NIC.** Felix's VMs allow 25 MiB UDP socket buffers. NATS gets
  the TCP equivalent on the broker and the generators: `tcp_rmem`/`tcp_wmem`
  maximum 25 MiB, `somaxconn` 4096, `tcp_slow_start_after_idle=0`. These stay
  set during interleaved Felix cells; they do not touch UDP. The NIC MTU is
  set to the one the Felix cells recorded (or `NATS_MTU`), checked end to end
  with a don't-fragment ping, recorded per cell, and a mismatch fails the cell.
- **Failed scrapes.** A failed metrics scrape on either system is recorded
  as `NA` and skipped; a cell with more than 5% of them is flagged in the
  summary (`ss_na_pct`), since the rate interpolates across the gap.
- **Measurement.** The same sampler (all `nats-server` threads; every `nats`
  process on a generator), the same window, the same summary, compared on
  records/s and payload MB/s.
- **Best configuration, not defaults.** The sweep above; `NATS_SERVER_ENV`
  (process environment) and `NATS_EXTRA_CONF` (server config) sweep further.
  `GOMAXPROCS` is left at the Go default, every core, and recorded.

Cannot be matched, and how each is handled:

- **Transport.** QUIC over UDP against NATS's protocol over TCP. Kernel limits
  are matched as above; the protocols are not. Felix cells report UDP receive
  drops, NATS cells the TCP counters (`tcp.*`, retransmits included).
- **Batching and acks.** A Felix batch is one publish with one ack and its
  in-flight window slides. NATS fast batch (2.14+) slides too and leads the
  pairing; `nats bench js pub async --batch N` sends N and waits for all N
  acks, so its window drains every round, and it is a secondary row. nats.go
  limits async publishes in flight to 4000 (`PublishAsyncMaxPending`), which
  nats bench does not raise, so async windows stop at 4000. A fast batch
  targets one stream, so fast-batch publishers are pinned to stream
  `index mod streams` instead of rotating.
- **Group commit.** Under `always`, NATS fsyncs per write per stream. Felix
  group-commits: one fsync serves every waiting publish. Both ack after the
  fsync; how many fsyncs that costs is the design difference being measured.
- **NATS's own recommendation.** NATS recommends R3 with the default sync
  interval for durability, not R1 with `sync_interval: always`. R1 `always` is
  run because it is the like-for-like pair for Felix's RF=1 OnCommit; the
  `default` rows show R1 under NATS's default sync. R1 streams also offer
  `persist_mode: async`, not run here.
- **Fire-and-forget.** Felix's fire-and-forget publish still appends. Core
  NATS publish to a subject without subscribers is routed and dropped. Its row
  is quoted by ingress records/s; the append column reads zero.
- **Latency.** Measured by `nats-latency.sh`, not by `nats bench`. See
  "Latency" below.
- **Authentication.** Felix clients present a JWT the broker verifies at
  connect; NATS runs without auth. A connect-time cost, outside the window.
- **TLS key exchange.** Felix's QUIC stack and Go's TLS may negotiate
  different key exchanges (Go's default includes hybrid X25519+ML-KEM). A
  one-off cost per connection, outside the steady-state window.
- **Deduplication.** Publishes carry no `Nats-Msg-Id`, so the stream's
  duplicate window costs nothing.
- **Implementation.** Go (garbage collected; `GOGC` is swept) against Rust.
  Nothing to match; noted.

#### Latency

`nats/nats-latency.sh` builds `nats/latency/` on generator 0
(`install-latency.sh`, the same fetch-and-build path as `deploy-loadgen.sh`)
and runs it beside felix-loadgen's own latency cells. `nats-latency` is a port
of felix-loadgen's `pubsub` scenario at batch 1, so both tools measure the
same thing the same way:

- One publisher, one subscriber on a second connection, both on generator 0.
- Closed loop with one publish in flight: the next publish starts when the
  last one is acknowledged. 2000 warmup publishes are discarded and 20000 are
  measured, at payloads 0, 256, 1024 and 4096 B. As in felix-loadgen, a
  payload under 16 B grows to 16.
- Before the subscriber exists, 50 acknowledged publishes in a row prove the
  server is ready. The subscriber then starts at the live tail.
- Ack latency is the time from just before the publish call to its
  acknowledgement. Delivery latency is the subscriber's receive time minus a
  timestamp the payload carries in its first 16 bytes (sequence number, then
  nanoseconds since the process started). Both ends read the same monotonic
  clock (`Instant`) in one process, so no clock sync is involved.
- Percentiles come from the full sorted list of microsecond samples, at
  index `round((n - 1) * q)`. No histogram. `stats.rs` and `framing.rs` are
  copied from felix-loadgen unchanged.
- The output is a `LOADGEN_JSON` line with felix-loadgen's field names
  (`ack_latency_us`, `delivery_latency_us`, each with `p50`, `p99`, `p999` and
  `max`), so `summarize.py` puts both in the same columns.

| Pair | Felix cell | NATS cell |
|---|---|---|
| `oncommit` | `perf-durable`, `on_commit` fsync | JetStream file stream, `sync_interval: always` |
| `periodic` | `perf-durable`, `periodic` fsync | JetStream file stream, default sync |
| `inmem` | `perf`, in-memory | JetStream memory stream |
| `core` | the `inmem` cell | core NATS publish and subscribe, no stream |

Cells are `felix-lat-<pair>-p<size>-t<n>` and `nats-lat-<pair>-p<size>-t<n>`.
Each trial runs Felix and NATS back to back, Felix first on odd trials and
NATS first on even ones. With the default `TRIALS=3`, Felix goes first twice.
Every cell starts from a wiped, trimmed store (a recreated stream for Felix under
`campaign-final.sh`), with the other system stopped
and the NIC MTU the Felix cells recorded. NATS connects over TLS with the
`install.sh` CA. The JetStream streams are R1, as Felix runs RF=1.

Why the NATS side is not handicapped:

- Both systems ack only once the record is stored at the pair's durability
  level. With `sync_interval: always`, NATS fsyncs before it acks, and Felix
  with `on_commit` and `FELIX_ACK_ON_COMMIT=1` does the same.
- Delivery goes through an ordered push consumer (`DeliverPolicy::New`, no
  acks, flow control), the lowest-latency JetStream consumer. JetStream
  delivers a message only after storing it, just as Felix fans out after the
  append commits. A core subscription on the stream's subject would get the
  message before it was stored. That would be faster, but it would not be the
  same measurement.
- `core` gives NATS its lightest path. Core publish has no ack, so the loop
  waits on a flush (PING/PONG) instead. That is one round trip, and nothing
  is stored. Read it as a floor, not as a pair for Felix's acked publish.
- The client is async-nats 0.50.0, pinned, on the same tokio multi-threaded
  runtime and with the same release profile (fat LTO, one codegen unit) as
  felix-loadgen. The ack timeout is 30 s, the same as felix-client's
  `ACK_WAIT_TIMEOUT`, so a slow fsync waits rather than erroring.

Shared limits:

- Neither tool has an open-loop (fixed-rate) mode, so both have the same
  coordinated-omission blind spot. A stall delays the next publish instead of
  queueing more, which hides queueing delay from p99 and above. The
  comparison is still like for like, but neither tail is what a client
  publishing at a fixed rate would see.
- felix-loadgen retries a publish that hits a routing transient and samples
  only the successful attempt (`publish_retries`). A single NATS server has
  no such transient, so `nats-latency` fails on any publish error and always
  reports `publish_retries: 0`.
