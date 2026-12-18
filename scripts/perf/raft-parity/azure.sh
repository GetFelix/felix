#!/usr/bin/env bash
# The Raft vs hybrid parity matrix on three Azure VMs. One entry point, one command per step:
#
#   azure.sh provision       three VMs in one resource group, one volume at /mnt/build on each
#                            (local NVMe on L series, else one Premium SSD v2 data disk)
#   azure.sh build           build the current revision on VM 3 and install it on all three
#   azure.sh build-baseline  the same for BASELINE_REF (default v0.7.3) into bin-baseline, with the gate's loadgen patches
#   azure.sh gate-smoke      the release gate's loop for one round of two cheap cells (~10 min)
#   azure.sh gate            the release gate's cells and rules (see below), judged by gate_perf.py
#   azure.sh smoke | run     the older Raft-vs-baseline parity matrix (run.sh); not the release gate
#   azure.sh fetch-results   collect the run's results and each VM's logs into one archive
#   azure.sh teardown        delete the resource group, then list what is left and fail if anything is
#   azure.sh all             provision, build, build-baseline, gate-smoke, gate, fetch-results, then
#                            teardown even on failure
#   azure.sh cost            the estimated cost per hour of the planned VMs; calls nothing
#   azure.sh status | ssh <1-3> [cmd]   what exists; a shell on a VM
#
# Nothing here runs `az vm run-command`: the orchestration is run.sh over ssh, the same
# scripts as on GCP (PARITY_PROVIDER=azure selects hosts.sh's Azure box list).
#
# The gate: the cell table, inputs and rules are .github/workflows/gate-perf.yml's (its Plan
# step runs here), the round loop is scripts/ci/gate-perf-rounds.sh (paired, alternating
# positions, A/A, 6/12/24 ladder) and the verdict is scripts/ci/gate_perf.py compare. Only the
# trial differs: azure-gate-cell.sh puts the brokers on the three VMs instead of one host.
# CELLS empty runs the workflow's default list: the 9 durable cells (rf1 and rf3, 1k and 64k,
# batch 64 and 1, plus rf3-1k-paced) and queue-p100. EXTRA_CELLS=fanout-1k-paced adds named-only cells.
#
# Settings (environment):
#   AZURE_SUBSCRIPTION_ID=<id>   REQUIRED by every command that calls az; every az call is
#                         pinned to it with --subscription, nothing falls back to the default
#   NAME=parity           names the resource group, felix-perf-parity-<NAME>, which is also what
#                         scripts/perf/cloud/teardown.sh takes as SESSION=parity-<NAME>
#   LOCATION=centralus    VM_SIZE=Standard_D16ls_v6   ZONE=1   MAX_HOURS=14 (1-23, see below)
#                         3 x 16 vCPUs; all three VMs and their disks sit in one zone
#   DATA_DISK=auto        auto: local NVMe for Standard_L* sizes, else premiumv2; or local|premiumv2
#   DISK_GIB=256 DISK_IOPS=12000 DISK_MBPS=500   the Premium SSD v2 disk, the same on all three
#   PLACEMENT=none|ppg    proximity placement group (default none: one zone is close enough)
#   SSH_PORT=22           443 also listens there, for networks that reset outbound :22
#   SSH_KEY_FILE=~/.ssh/id_ed25519.pub   OPERATOR_CIDR=<your ip>/32 (default: looked up)
#   ROUNDS=ladder|6|12|24 (gate) or 2 (run)  CELLS SIDES ...  anything run.sh reads passes through
#   BASELINE_REF=v0.7.3   the release the gate compares against
#   KEEP=1                `all` leaves the VMs up
#   DRY_RUN=1             provision/teardown print their az commands and change nothing
#
# MAX_HOURS is the hard limit. Each VM is set to deallocate at that clock time (az vm
# auto-shutdown; billing stops on deallocation, the disks and IPs remain until teardown), the
# group carries an autoTeardownAfter tag, and gate, run and smoke stop themselves at the
# deadline recorded at provision (deallocating the VMs; disks bill until teardown), so `all`
# then fetches results and tears down. Every resource carries the tag
# felix-perf=parity-<NAME> and lives in the one group.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
top="$(git -C "$here" rev-parse --show-toplevel)"

: "${NAME:=parity}" "${LOCATION:=centralus}" "${VM_SIZE:=Standard_D16ls_v6}" "${MAX_HOURS:=14}"
: "${ZONE:=1}" "${DATA_DISK:=auto}" "${DISK_GIB:=256}" "${DISK_IOPS:=12000}" "${DISK_MBPS:=500}"
: "${PLACEMENT:=none}" "${SSH_PORT:=22}" "${SSH_KEY_FILE:=$HOME/.ssh/id_ed25519.pub}"
[[ "$NAME" =~ ^[a-z0-9][a-z0-9-]{0,30}$ ]] || { echo "!! NAME must be lowercase letters, digits and dashes" >&2; exit 2; }
[[ "$SSH_PORT" =~ ^[0-9]{1,5}$ ]] || { echo "!! SSH_PORT must be a number" >&2; exit 2; }
# Azure's auto-shutdown takes a clock time (HHMM), so the limit has to stay under a day.
[[ "$MAX_HOURS" =~ ^([1-9]|1[0-9]|2[0-3])$ ]] || { echo "!! MAX_HOURS must be a whole number from 1 to 23" >&2; exit 2; }
[[ "$DISK_GIB" =~ ^[0-9]{1,5}$ && "$DISK_IOPS" =~ ^[0-9]{1,6}$ && "$DISK_MBPS" =~ ^[0-9]{1,5}$ ]] \
  || { echo "!! DISK_GIB, DISK_IOPS and DISK_MBPS must be numbers" >&2; exit 2; }
[[ "$ZONE" =~ ^[1-3]?$ ]] || { echo "!! ZONE must be 1, 2, 3 or empty" >&2; exit 2; }
case "$DATA_DISK" in
  auto) case "$VM_SIZE" in Standard_L[0-9]*) DATA_DISK=local ;; *) DATA_DISK=premiumv2 ;; esac ;;
  local|premiumv2) ;;
  *) echo "!! DATA_DISK must be auto, local or premiumv2" >&2; exit 2 ;;
esac
# Premium SSD v2 exists only in a zone, and the disk must be in its VM's zone.
[ "$DATA_DISK" != premiumv2 ] || [ -n "$ZONE" ] || { echo "!! DATA_DISK=premiumv2 needs a ZONE" >&2; exit 2; }

GROUP="felix-perf-parity-$NAME"
TAG="parity-$NAME"
HOME_DIR="${PARITY_HOME:-$top/.scratch/raft-parity-azure}"
STATE="$HOME_DIR/$NAME"
export PARITY_PROVIDER=azure PARITY_STATE="$STATE"
R=/mnt/build/raft-parity
AZ_USER=felix

sub=${1:-}; [ $# -eq 0 ] || shift
case "$sub" in
  provision|build|build-baseline|gate-smoke|gate|smoke|run|run-limited|fetch-results|teardown|all|status|ssh|cost) ;;
  *) sed -n '2,56p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac

mkdir -p "$STATE/logs"; chmod 700 "$STATE"
LOG="$STATE/logs/$sub-$(date -u +%Y%m%dT%H%M%SZ).log"
# status and ssh are interactive; everything else logs to a file as it prints.
case "$sub" in status|ssh) ;; *) exec > >(tee -a "$LOG") 2>&1 ;; esac

log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die() { echo "!! $*" >&2; exit 1; }
need() { type -P "$1" >/dev/null || die "$1 is not installed"; }

# The subscription is explicit or nothing runs. Every az call below goes through this function,
# which pins it with --subscription, so a login that defaults to another tenant is never used.
# Commands that never call az (build, gate, ssh, cost) do not need it.
need_subscription() {
  [[ "${AZURE_SUBSCRIPTION_ID:-}" =~ ^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$ ]] \
    || die "set AZURE_SUBSCRIPTION_ID to the subscription id (a GUID) to use; this script never picks a default"
}
# The binary is looked up once: `command az` inside a function named az misbehaves in a
# backgrounded function on bash 3.2 (macOS), where it silently ended the VM creations.
AZ_BIN=$(type -P az || true)
az() { need_subscription; "${AZ_BIN:?az is not installed}" "$@" --subscription "$AZURE_SUBSCRIPTION_ID"; }
# cli prints the command instead of running it under DRY_RUN=1.
cli() { if [ "${DRY_RUN:-0}" = 1 ]; then printf '+'; printf ' %q' "$@"; printf ' --subscription %s\n' "${AZURE_SUBSCRIPTION_ID:-<unset>}"; else "$@"; fi; }

load_cloud() { need az; need_subscription; }

# Approximate pay-as-you-go list prices in USD per hour for Linux in a US region, from the
# public price list, kept here so the plan prints without calling any pricing API. Check the
# portal before a long run; a size that is not listed has to be added on purpose.
vm_price() {
  case "$1" in
    Standard_D8ls_v6) echo 0.34 ;;  Standard_D16ls_v6) echo 0.68 ;;  Standard_D32ls_v6) echo 1.36 ;;
    Standard_D16s_v6) echo 0.77 ;;  Standard_D16as_v5) echo 0.69 ;;  Standard_D16ds_v5) echo 0.91 ;;
    Standard_E16s_v5) echo 1.01 ;;  Standard_L8s_v3) echo 0.78 ;;    Standard_L16s_v3) echo 1.56 ;;
    *) die "no price for $1 in vm_price; add it to the table in $0 before using it" ;;
  esac
}
# Per VM besides compute: 128 GiB Premium OS disk, a Standard public IP, and the Premium SSD v2
# data disk unless the size has local NVMe. About $0.03 + $0.005 + $0.12 an hour.
extras_price() { if [ "$DATA_DISK" = premiumv2 ]; then echo 0.155; else echo 0.035; fi; }
print_cost() {
  local vm ex
  vm=$(vm_price "$VM_SIZE"); ex=$(extras_price)
  awk -v vm="$vm" -v ex="$ex" -v h="$MAX_HOURS" -v size="$VM_SIZE" 'BEGIN {
    per = 3 * (vm + ex)
    printf "estimated cost: 3 x %s at $%.2f/h + $%.3f/h disks and IP each = $%.2f/h; the %d h limit caps compute at about $%.0f\n", size, vm, ex, per, h, per * h }'
}

hosts_loaded() { [ -f "$STATE/hosts.env" ]; }
load_hosts() {
  hosts_loaded || die "no VMs recorded for NAME=$NAME; run azure.sh provision"
  # shellcheck source=hosts.sh
  . "$here/hosts.sh"
}
ssh_box() { host_raw "$@"; }

# vcpus <size>: the digits after the series letters, Standard_L8as_v4 -> 8
vcpus() { echo "$1" | sed -E 's/^Standard_[A-Za-z]+([0-9]+).*/\1/'; }

# ---------------------------------------------------------------- provision
preflight() {
  need az; need jq; need ssh; need curl; need_subscription
  print_cost
  [ -f "$SSH_KEY_FILE" ] || die "no ssh public key at $SSH_KEY_FILE (set SSH_KEY_FILE)"
  [ -f "${SSH_KEY_FILE%.pub}" ] || die "no private key at ${SSH_KEY_FILE%.pub}"
  local n fam used limit need_cores tused tlimit
  n=$(vcpus "$VM_SIZE"); need_cores=$((n * 3))
  fam=$(az vm list-skus -l "$LOCATION" --size "$VM_SIZE" --query '[0].family' -o tsv 2>/dev/null || true)
  [ -n "$fam" ] || die "$VM_SIZE is not offered in $LOCATION for this subscription"
  local usage
  usage=$(az vm list-usage -l "$LOCATION" -o json)
  read -r used limit < <(jq -r --arg f "$fam" '.[] | select(.name.value == $f) | "\(.currentValue) \(.limit)"' <<<"$usage") || true
  read -r tused tlimit < <(jq -r '.[] | select(.name.value == "cores") | "\(.currentValue) \(.limit)"' <<<"$usage") || true
  [ -n "${used:-}" ] && [ -n "${tused:-}" ] || die "no quota line for $fam or total cores in $LOCATION (az vm list-usage answered differently than expected)"
  log "quota in $LOCATION: $fam $used/$limit used, total regional cores $tused/$tlimit; need $need_cores"
  if [ $((limit - used)) -lt "$need_cores" ] || [ $((tlimit - tused)) -lt "$need_cores" ]; then
    cat >&2 <<EOF
!! not enough vCPU quota for 3 x $VM_SIZE ($need_cores vCPUs).
   Either raise the "$fam" and total regional cores quota in $LOCATION to at least $need_cores
   (Portal: Quotas > Compute; usually approved within minutes), or use a smaller size that fits:
     VM_SIZE=Standard_D8ls_v6 $0 provision    # 24 vCPUs; slower per box, same disk setup
EOF
    exit 1
  fi
}

render_cloud_init() {
  local out="$STATE/cloud-init.yaml" stanza=""
  [ "$SSH_PORT" = 22 ] || stanza="Port $SSH_PORT"
  sed -e "s|__SSH_PORT_STANZA__|$stanza|" -e "s|__DATA_DISK__|$DATA_DISK|" -e "s|__DISK_GIB__|$DISK_GIB|" \
    "$here/azure-cloud-init.yaml" > "$out"
  echo "$out"
}

create_vm() { # <i> <ci-file> <vnet> <subnet> <nsg>
  local i=$1 ci=$2 vm="felixperf-parity-$1" have
  # The exit status of az vm show is not used: a missing VM is the normal case.
  have=$(az vm show -g "$GROUP" -n "$vm" --query name -o tsv 2>/dev/null || true)
  if [ -n "$have" ]; then log "$vm already exists"; return 0; fi
  local ppg=() zone=() disk=()
  [ "$PLACEMENT" != ppg ] || ppg=(--ppg felixperf-parity-ppg)
  [ -z "$ZONE" ] || zone=(--zone "$ZONE")
  if [ "$DATA_DISK" = premiumv2 ]; then
    # Created first and named at VM creation; both live in the group, so teardown takes them.
    # Premium SSD v2 has no host caching and the v6 sizes attach remote disks over NVMe.
    cli az disk create -g "$GROUP" -n "$vm-data" -l "$LOCATION" --zone "$ZONE" --sku PremiumV2_LRS \
      --size-gb "$DISK_GIB" --disk-iops-read-write "$DISK_IOPS" --disk-mbps-read-write "$DISK_MBPS" \
      --logical-sector-size 4096 --tags "felix-perf=$TAG" -o none
    disk=(--attach-data-disks "$vm-data" --disk-controller-type NVMe)
  fi
  # ${ppg[@]+...}: an empty array is an unset variable to bash 3.2 under set -u.
  cli az vm create -g "$GROUP" -n "$vm" -l "$LOCATION" --size "$VM_SIZE" \
    --image Canonical:ubuntu-24_04-lts:server:latest \
    --admin-username "$AZ_USER" --ssh-key-values "$(cat "$SSH_KEY_FILE")" --authentication-type ssh \
    --custom-data "$ci" --os-disk-size-gb 128 --storage-sku Premium_LRS \
    --vnet-name felixperf-parity-vnet --subnet nodes --nsg felixperf-parity-nsg --nsg-rule NONE \
    --public-ip-sku Standard --public-ip-address "$vm-ip" --accelerated-networking true \
    --tags "felix-perf=$TAG" ${ppg[@]+"${ppg[@]}"} ${zone[@]+"${zone[@]}"} ${disk[@]+"${disk[@]}"} -o none
}

cmd_provision() {
  preflight
  load_cloud
  local ci cidr stop stop_hm p i pids=()
  ci=$(render_cloud_init)
  cidr=${OPERATOR_CIDR:-$(curl -fsS https://api.ipify.org)/32}
  stop=$(date -u -v+"$MAX_HOURS"H '+%Y-%m-%dT%H:%M:%SZ' 2>/dev/null || date -u -d "+$MAX_HOURS hours" '+%Y-%m-%dT%H:%M:%SZ')
  # az group create would overwrite the tags of a group that is not ours, and teardown trusts them.
  if [ "${DRY_RUN:-0}" != 1 ] && [ "$(az group exists -n "$GROUP")" = true ]; then
    [ "$(az group show -n "$GROUP" --query 'tags."felix-perf"' -o tsv)" = "$TAG" ] \
      || die "$GROUP exists and was not made by this script; pick another NAME"
    [ "${FRESH_ONLY:-0}" != 1 ] || die "$GROUP already exists (a KEEP=1 leftover?); run teardown first"
  fi
  local dd="$DATA_DISK"
  [ "$DATA_DISK" != premiumv2 ] || dd="premiumv2 ($DISK_GIB GiB, $DISK_IOPS IOPS, $DISK_MBPS MB/s)"
  log "provisioning 3 x $VM_SIZE in $LOCATION${ZONE:+ zone $ZONE} as $GROUP, data on $dd, ssh from $cidr"
  log "if this fails part way, run: $0 teardown"
  cli az group create -n "$GROUP" -l "$LOCATION" --tags "felix-perf=$TAG" "autoTeardownAfter=$stop" -o none
  [ "$PLACEMENT" != ppg ] || cli az ppg create -g "$GROUP" -n felixperf-parity-ppg -l "$LOCATION" --type Standard --tags "felix-perf=$TAG" -o none
  cli az network nsg create -g "$GROUP" -n felixperf-parity-nsg -l "$LOCATION" --tags "felix-perf=$TAG" -o none
  local ports="22"; [ "$SSH_PORT" = 22 ] || ports="22 $SSH_PORT"
  local prio=100
  for p in $ports; do
    cli az network nsg rule create -g "$GROUP" --nsg-name felixperf-parity-nsg -n "ssh-$p" --priority "$prio" \
      --access Allow --protocol Tcp --direction Inbound --source-address-prefixes "$cidr" \
      --destination-port-ranges "$p" -o none
    prio=$((prio + 10))
  done
  cli az network vnet create -g "$GROUP" -n felixperf-parity-vnet -l "$LOCATION" \
    --address-prefixes 10.50.0.0/16 --subnet-name nodes --subnet-prefixes 10.50.1.0/24 \
    --tags "felix-perf=$TAG" -o none
  # Whatever goes wrong from here, the group goes: a half-built group has VMs with no
  # auto-shutdown and no deadline. `all` has its own trap for this.
  PROVISION_DONE=0
  [ "${IN_ALL:-0}" = 1 ] || trap 'rc=$?; trap - EXIT; if [ "$PROVISION_DONE" != 1 ] && [ "${DRY_RUN:-0}" != 1 ]; then echo "!! provision failed (exit $rc); deleting $GROUP" >&2; ( cmd_teardown ) || echo "!! TEARDOWN FAILED: run $0 teardown" >&2; fi; exit $rc' EXIT
  for i in 1 2 3; do
    create_vm "$i" "$ci" & pids+=($!)
  done
  local failed=0
  for p in "${pids[@]}"; do wait "$p" || failed=1; done
  [ "$failed" = 0 ] || die "a VM failed to create (capacity? try PLACEMENT=none or another LOCATION); see above"
  # Backstop: deallocate each VM at the same clock time the tag names.
  stop_hm=$(date -u -v+"$MAX_HOURS"H +%H%M 2>/dev/null || date -u -d "+$MAX_HOURS hours" +%H%M)
  for i in 1 2 3; do
    cli az vm auto-shutdown -g "$GROUP" -n "felixperf-parity-$i" --time "$stop_hm" -o none \
      || die "could not set the auto-shutdown on box $i; run: $0 teardown"
  done
  [ "${DRY_RUN:-0}" != 1 ] || { log "dry run: nothing created"; return 0; }
  date -u -v+"$MAX_HOURS"H +%s > "$STATE/deadline" 2>/dev/null || date -u -d "+$MAX_HOURS hours" +%s > "$STATE/deadline"
  tag_audit
  write_hosts
  wait_ready
  PROVISION_DONE=1
  log "ready. Next: $0 build"
}

# Everything in the group must carry the tag teardown and the cost report rely on. What az left
# untagged gets it now; the group is the real boundary, since teardown deletes all of it.
tag_audit() {
  local id n=0
  while read -r id; do
    [ -n "$id" ] || continue
    az tag update --resource-id "$id" --operation Merge --tags "felix-perf=$TAG" -o none && n=$((n + 1))
  done < <(az resource list -g "$GROUP" --query "[?tags.\"felix-perf\" != '$TAG'].id" -o tsv)
  log "tags: $n resource(s) in $GROUP needed the felix-perf tag"
}

write_hosts() {
  local json i
  json=$(az vm list-ip-addresses -g "$GROUP" -o json)
  {
    echo "# written by azure.sh provision; $(date -u +%FT%TZ)"
    echo "AZ_GROUP=$GROUP"
    echo "AZ_USER=$AZ_USER"
    echo "AZ_KEY=${SSH_KEY_FILE%.pub}"
    echo "AZ_SSH_PORT=$SSH_PORT"
    for i in 1 2 3; do
      jq -r --arg n "felixperf-parity-$i" --argjson i "$i" --arg size "$VM_SIZE" '
        .[] | select(.virtualMachine.name == $n) | .virtualMachine.network as $net |
        "AZ_PUB_\($i)=\($net.publicIpAddresses[0].ipAddress)\nAZ_IP_\($i)=\($net.privateIpAddresses[0])\nAZ_SIZE_\($i)=\($size)"' <<<"$json"
    done
  } > "$STATE/hosts.env"
  chmod 600 "$STATE/hosts.env"
  [ "$(grep -c '^AZ_PUB_' "$STATE/hosts.env")" = 3 ] || die "could not read the VMs' addresses"
}

wait_ready() {
  load_hosts
  local b deadline=$(( $(date +%s) + 1200 ))
  for b in 1 2 3; do
    log "waiting for box $b (cloud-init: packages, data volume, rustup)"
    until ssh_box "$b" "test -e /var/lib/parity-ready || test -e /var/lib/parity-failed" 2>/dev/null; do
      [ "$(date +%s)" -lt "$deadline" ] || die "box $b not ready after 20 min; check: $0 ssh $b 'cloud-init status --long'"
      sleep 15
    done
    ssh_box "$b" "test ! -e /var/lib/parity-failed" || die "box $b: $(ssh_box "$b" 'cat /var/lib/parity-failed')"
  done
  for b in 1 2 3; do
    ssh_box "$b" "bash -s" <<'REMOTE' | sed "s/^/box $b: /"
set -e
mountpoint -q /mnt/build && test -w /mnt/build || { echo "/mnt/build is not a writable mount" >&2; exit 1; }
echo "$(nproc) cpus, $(awk '/MemTotal/{printf "%d GiB", $2/1048576}' /proc/meminfo), volume $(cat /var/lib/parity-disk), $(df -h --output=size /mnt/build | tail -1 | xargs)"
# What an fsync costs here, kept with the run. A managed disk shows about a millisecond.
mkdir -p /mnt/build/raft-parity
fio --name=fsync --filename=/mnt/build/fio.tmp --size=256M --bs=4k --rw=write --fsync=1 \
  --runtime=10 --time_based --output-format=json > /mnt/build/raft-parity/fio-fsync.json
rm -f /mnt/build/fio.tmp
jq -r '.jobs[0].write | "4 KiB write + fsync: \(.iops | floor) iops, mean \((.lat_ns.mean / 1000) | floor) us"' /mnt/build/raft-parity/fio-fsync.json
REMOTE
  done
}

# ---------------------------------------------------------------- build
cmd_build() {
  load_hosts
  if [ -n "${BASELINE_REF:-}" ]; then cmd_build_baseline; return; fi
  log "building rev $(git -C "$top" rev-parse --short HEAD) on box 3; first build takes 20-40 min, later ones reuse the target dir"
  "$here/build.sh"
}

# The release the gate compares against, built from its tag with the gate's loadgen patches.
cmd_build_baseline() {
  load_hosts
  local ref=${BASELINE_REF:-v0.7.3}
  hosts_have_head_build || die "build the current revision first: $0 build"
  log "building baseline $ref on box 3 (its own loadgen, patched as the gate patches it)"
  BASELINE_REF=$ref "$here/build.sh"
}
hosts_have_head_build() { ssh_box 3 "test -s $R/bin/SHA256SUMS"; }

# ---------------------------------------------------------------- run (the older parity matrix)
# Refuse to measure a revision other than the one in the tree, and anything but a quiet box.
check_installed() {
  load_hosts
  local b rev want
  want=$(git -C "$top" rev-parse HEAD)
  for b in 1 2 3; do
    ssh_box "$b" "test -w /mnt/build" || die "box $b is not reachable or /mnt/build is not writable"
    rev=$(ssh_box "$b" "head -1 $R/bin/REV 2>/dev/null" || true)
    [ -n "$rev" ] || die "box $b has no build; run: $0 build"
    [ "$rev" = "$want" ] || [ "${ALLOW_STALE:-0}" = 1 ] \
      || die "box $b holds $rev but this tree is at $want; run: $0 build (or ALLOW_STALE=1)"
  done
}

cmd_smoke() {
  check_installed
  log "smoke: one round, single-node and RF 3 cells, raft only, 15 s each"
  CELLS="${CELLS:-single-oncommit-lat rf3-oncommit-lat rf3-oncommit-tput}" ROUNDS=${ROUNDS:-1} \
    SIDES=${SIDES:-raft} SECS=${SECS:-15} LAT_SECS=${LAT_SECS:-15} BOXES="1 2 3" OUT="${OUT:-$STATE/runs/$(date -u +%Y%m%dT%H%M%SZ)-smoke}" \
    with_deadline "$here/run.sh"
}

cmd_run() {
  check_installed
  export ROUNDS=${ROUNDS:-2}
  if [ $((ROUNDS % 6)) -ne 0 ]; then
    log "ROUNDS=$ROUNDS is not a multiple of 6: generator placement will not be balanced (summarize.py says so in the report)"
  fi
  log "running the matrix: ROUNDS=$ROUNDS SIDES=${SIDES:-raft baseline}; keep this machine awake and on the network"
  local pre=()
  command -v caffeinate >/dev/null && pre=(caffeinate -i)
  SIDES="${SIDES:-raft baseline}" BOXES="1 2 3" with_deadline ${pre[@]+"${pre[@]}"} "$here/run.sh"
}


# ---------------------------------------------------------------- the release gate
# Stops the command when the limit recorded at provision passes, with its children.
kill_tree() {
  local pid=$1 c
  for c in $(pgrep -P "$pid" 2>/dev/null || true); do kill_tree "$c"; done
  kill -TERM "$pid" 2>/dev/null || true
}
# At the deadline the VMs are deallocated so compute stops billing. Teardown is left to
# the operator (or `all`): the results may still be needed from the disks.
deadline_deallocate() {
  local i
  for i in 1 2 3; do az vm deallocate -g "$GROUP" -n "felixperf-parity-$i" --no-wait -o none || true; done
  echo "!! the VMs are deallocated, but their disks and addresses keep billing until: $0 teardown" >&2
}
# guard_start <pid>: a watchdog for that job; guard_stop after it has been waited for.
guard_start() {
  local left=$((MAX_HOURS * 3600))
  [ ! -f "$STATE/deadline" ] || left=$(( $(cat "$STATE/deadline") - $(date +%s) ))
  [ "$left" -gt 0 ] || { kill_tree "$1"; deadline_deallocate; die "the $MAX_HOURS h limit passed; collect what you need and run: $0 teardown"; }
  log "hard limit: this stops in $((left / 60)) min"
  ( sleep "$left"; echo "!! the $MAX_HOURS h limit is up; stopping" >&2; deadline_deallocate; kill_tree "$1"; sleep 20; kill -KILL "$1" 2>/dev/null ) &
  GUARD_PID=$!
}
# The watchdog's sleep must go too, or it holds this command's output open until the limit.
guard_stop() { kill_tree "$GUARD_PID"; wait "$GUARD_PID" 2>/dev/null || true; }
with_deadline() {
  local pid rc=0
  "$@" & pid=$!
  guard_start "$pid"
  wait "$pid" || rc=$?
  guard_stop
  return $rc
}

# The head build must be this tree's revision and the baseline the tag, on every box, and
# the boxes must hold node.sh and no runs from before.
gate_prepare_boxes() {
  load_hosts
  local b rev want bl base_want brev
  want=$(git -C "$top" rev-parse HEAD)
  bl=${BASELINE_REF:-v0.7.3}
  base_want="$bl $(git -C "$top" rev-parse "refs/tags/$bl^{commit}")" \
    || die "no tag $bl here; run: git fetch --tags"
  for b in 1 2 3; do
    ssh_box "$b" "test -w /mnt/build" || die "box $b is not reachable or /mnt/build is not writable"
    rev=$(ssh_box "$b" "head -1 $R/bin/REV 2>/dev/null" || true)
    [ -n "$rev" ] || die "box $b has no build; run: $0 build"
    [ "$rev" = "$want" ] || [ "${ALLOW_STALE:-0}" = 1 ] || die "box $b holds $rev but this tree is at $want; run: $0 build (or ALLOW_STALE=1)"
    brev=$(ssh_box "$b" "head -1 $R/bin-baseline/REV 2>/dev/null" || true)
    [ "$brev" = "$base_want" ] || die "box $b has baseline '${brev:-none}', not '$base_want'; run: $0 build-baseline"
    ssh_box "$b" "set -e; cd $R/bin && sha256sum -c --quiet SHA256SUMS; cd $R/bin-baseline && sha256sum -c --quiet SHA256SUMS" \
      || die "box $b: the installed binaries do not match their checksums"
    ssh_box "$b" "mkdir -p $R/hold $R/run && cat > $R/node.sh" < "$here/node.sh"
    ssh_box "$b" "bash $R/node.sh clean-runs" || die "box $b is not clean"
  done
}

# run-limited <command...>: any command under the same hard limit (used by the tests).
cmd_run_limited() { with_deadline "$@"; }

# gate [smoke]: the workflow's Plan step, gate-perf-rounds.sh with the Azure trial, then the gate's own verdict.
cmd_gate() {
  local mode=${1:-full} runid cells rounds planned specs targets head_env gdir allow=() secs rc=0
  need jq; need python3
  gate_prepare_boxes
  runid=gate-$(date -u +%Y%m%dT%H%M%SZ)
  # CELLS empty means the workflow's own default list; the Plan step expands it.
  cells=${CELLS:-}
  rounds=${ROUNDS:-ladder}; secs=${SECONDS_PER_TRIAL:-30}
  if [ "$mode" = smoke ]; then runid=$runid-smoke; cells=${CELLS:-rf3-1k-b1,rf1-1k}; rounds=6; secs=${SECONDS_PER_TRIAL:-10}; fi
  planned=$(cd "$top" && BASELINE=${BASELINE_REF:-v0.7.3} SECONDS_PER_TRIAL=$secs CELLS=$cells ROUNDS=$rounds \
    BASELINE_ENGINE=${BASELINE_ENGINE:-} HEAD_ENV=${HEAD_ENV:-} IN_FLIGHT=${IN_FLIGHT:-} CLUSTER=${CLUSTER:-on} scripts/ci/gate-plan.sh)
  specs=$(sed -n 's/^specs=//p' <<<"$planned"); targets=$(sed -n 's/^targets=//p' <<<"$planned")
  cells=$(sed -n 's/^cells=//p' <<<"$planned"); head_env=$(sed -n 's/^head_env=//p' <<<"$planned")
  if [ -n "${EXTRA_CELLS:-}" ] && [ "$mode" != smoke ] && [ -z "${CELLS:-}" ]; then
    # The default list plus named-only cells (for example fanout-1k-paced), planned again so they are checked.
    planned=$(cd "$top" && BASELINE=${BASELINE_REF:-v0.7.3} SECONDS_PER_TRIAL=$secs CELLS="$cells,$EXTRA_CELLS" ROUNDS=$rounds \
      BASELINE_ENGINE=${BASELINE_ENGINE:-} HEAD_ENV=${HEAD_ENV:-} IN_FLIGHT=${IN_FLIGHT:-} CLUSTER=${CLUSTER:-on} scripts/ci/gate-plan.sh)
    specs=$(sed -n 's/^specs=//p' <<<"$planned"); targets=$(sed -n 's/^targets=//p' <<<"$planned")
    cells=$(sed -n 's/^cells=//p' <<<"$planned"); head_env=$(sed -n 's/^head_env=//p' <<<"$planned")
  fi
  [ "$mode" != smoke ] || targets=1
  gdir=$STATE/gate/$runid; mkdir -p "$gdir/baseline" "$gdir/head"
  git -C "$top" rev-parse HEAD > "$gdir/head/loadgen.version"
  git -C "$top" rev-parse "refs/tags/${BASELINE_REF:-v0.7.3}^{commit}" > "$gdir/baseline/loadgen.version"
  {
    echo "runid $runid"; echo "head $(git -C "$top" rev-parse HEAD)"; echo "baseline ${BASELINE_REF:-v0.7.3}"
    echo "cells $cells"; echo "targets $targets"; echo "seconds_per_trial $secs"; echo "vm_size $VM_SIZE x3 in $LOCATION"
    for b in 1 2 3; do echo "box$b $(ssh_box "$b" "bash $R/node.sh sysinfo")"; done
  } | tee "$gdir/run.env"
  print_cost
  log "gate $runid: cells $cells, rounds $targets, $secs s a trial"
  # The gate's inputs, as the workflow sets them: both releases read these two variables.
  (
    export BASELINE=${BASELINE_REF:-v0.7.3} SECONDS_PER_TRIAL=$secs CELL_SPECS=$specs TARGETS=$targets
    export BASELINE_ENGINE=${BASELINE_ENGINE:-} HEAD_ENV=$head_env IN_FLIGHT=${IN_FLIGHT:-} CLUSTER=${CLUSTER:-on}
    export FELIX_DURABLE_FSYNC_MODE=periodic FELIX_DURABLE_FSYNC_INTERVAL_MS=250
    export GATE_DIR=$gdir UP_LOG_DIR=$gdir/up-logs CAPTURE_DIR=
    export GATE_CELL=$here/azure-gate-cell.sh GATE_REMOTE=1 GATE_RUNID=$runid
    exec "$top/scripts/ci/gate-perf-rounds.sh"
  ) > >(tee "$gdir/driver.log") 2>&1 &
  local dpid=$!
  guard_start "$dpid"
  wait "$dpid" || rc=$?
  guard_stop
  case "${BASELINE_REF:-v0.7.3}" in v0.7.*) allow=(--single-node-allowance) ;; esac
  [ -s "$gdir/results.jsonl" ] || die "no trial produced a row; see $gdir/driver.log"
  # A smoke round decides nothing; the verdict here only proves the comparison runs.
  python3 "$top/scripts/ci/gate_perf.py" compare "$gdir/results.jsonl" --aa ${allow[@]+"${allow[@]}"} --expect-cells "$cells" \
    --json "$gdir/verdict.json" | tee "$gdir/verdict.md" || { [ "$mode" = smoke ] || rc=1; }
  log "results: $gdir (verdict.md, results.jsonl, up-logs/)"
  return "$rc"
}

# ---------------------------------------------------------------- fetch-results
cmd_fetch_results() {
  load_hosts
  local run=${RUN:-} dir b arch gdir
  gdir=$(find "$STATE/gate" -mindepth 1 -maxdepth 1 -type d ! -name '*-smoke' 2>/dev/null | sort | tail -1 || true)
  if [ -z "$run" ] && [ -n "$gdir" ]; then
    # A gate run: its results are already local; add each VM's identity and fsync probe.
    for b in 1 2 3; do
      mkdir -p "$gdir/boxes/box$b"
      ssh_box "$b" "cd $R && tar -c bin/REV bin/SHA256SUMS bin-baseline/REV bin-baseline/SHA256SUMS fio-fsync.json 2>/dev/null" 2>/dev/null \
        | tar -x -C "$gdir/boxes/box$b" 2>/dev/null || log "box $b: no box-side files to collect"
    done
    arch="$STATE/$(basename "$gdir").tar.gz"
    tar -czf "$arch" -C "$STATE/gate" "$(basename "$gdir")"
    log "gate $(basename "$gdir"): $(grep -c '| pass |' "$gdir/verdict.md" 2>/dev/null || true) rows pass, $(grep -c '| FAIL' "$gdir/verdict.md" 2>/dev/null || true) fail (verdict.md)"
    log "report:  $gdir/verdict.md"
    log "archive: $arch"
    return 0
  fi
  if [ -z "$run" ]; then run=$(find "$STATE/runs" -mindepth 1 -maxdepth 1 -type d ! -name '*-smoke' 2>/dev/null | sort | tail -1 | xargs -n1 basename 2>/dev/null || true); fi
  [ -n "$run" ] || die "no run under $STATE"
  dir="$STATE/runs/$run"
  [ -f "$dir/cells.tsv" ] || die "$dir has no cells.tsv (an unfinished run?)"
  python3 "$here/summarize.py" "$dir" > /dev/null || true
  for b in 1 2 3; do
    mkdir -p "$dir/boxes/box$b"
    ssh_box "$b" "cd $R && tar -c hold bin/REV bin/SHA256SUMS fio-fsync.json 2>/dev/null" 2>/dev/null \
      | tar -x -C "$dir/boxes/box$b" 2>/dev/null || log "box $b: no box-side logs to collect"
  done
  arch="$STATE/parity-$run.tar.gz"
  tar -czf "$arch" -C "$STATE/runs" "$run"
  log "run $run: $(grep -m1 '^Verdict' "$dir/results.md" 2>/dev/null || echo 'no verdict')"
  log "report:  $dir/results.md"
  log "archive: $arch"
}

# ---------------------------------------------------------------- teardown
# Deletes the group, waits for it to go, then lists what is left in the subscription under this
# run's tag. Anything left fails the command, so a leak is never silent.
leftovers() {
  local g r
  g=$(az group list --query "[?name=='$GROUP' || tags.\"felix-perf\"=='$TAG'].name" -o tsv)
  r=$(az resource list --tag "felix-perf=$TAG" --query '[].id' -o tsv)
  printf '%s\n%s\n' "$g" "$r" | sed '/^$/d'
}
cmd_teardown() {
  load_cloud
  if [ "${DRY_RUN:-0}" != 1 ]; then
    local ex
    ex=$(az group exists -n "$GROUP") || die "az group exists failed (login expired?); fix that and run teardown again"
    if [ "$ex" = true ]; then
      # Only ever delete a group this script made.
      [ "$(az group show -n "$GROUP" --query "tags.\"felix-perf\"" -o tsv)" = "$TAG" ] \
        || die "$GROUP is not tagged felix-perf=$TAG; refusing to delete it"
    elif [ "$ex" != false ]; then
      die "unexpected answer from az group exists: '$ex'"
    fi
  fi
  close_masters
  if [ "${DRY_RUN:-0}" = 1 ]; then cli az group delete -n "$GROUP" --yes --no-wait; return 0; fi
  [ "$ex" = false ] || { log "deleting $GROUP"; cli az group delete -n "$GROUP" --yes --no-wait; }
  local i
  for i in $(seq 1 90); do
    [ "$(az group exists -n "$GROUP" 2>/dev/null)" = false ] && break
    sleep "${TEARDOWN_POLL_SECS:-10}"
  done
  [ "$(az group exists -n "$GROUP" 2>/dev/null)" = false ] || die "$GROUP still exists after 15 min; check: az group show -n $GROUP, and run teardown again"
  [ ! -f "$STATE/hosts.env" ] || mv "$STATE/hosts.env" "$STATE/hosts.env.deleted"
  rm -f "$STATE/deadline"
  local left
  left=$(leftovers)
  if [ -n "$left" ]; then
    echo "!! still present under felix-perf=$TAG:" >&2; echo "$left" >&2
    die "teardown left resources behind; delete them, then run teardown again"
  fi
  log "$GROUP is deleted and no resource tagged felix-perf=$TAG remains"
}

close_masters() {
  [ -f "$STATE/hosts.env" ] || return 0
  local b
  # shellcheck source=hosts.sh
  . "$here/hosts.sh" 2>/dev/null || return 0
  for b in 1 2 3; do
    ssh -O exit -o ControlPath="/tmp/fpcm-%C" -i "$AZ_KEY" -p "$AZ_SSH_PORT" "$AZ_USER@$(_az_var PUB "$b")" 2>/dev/null || true
  done
}

# ---------------------------------------------------------------- all, status, ssh
cmd_all() {
  need_subscription
  IN_ALL=1
  # The group is torn down whatever happens after this line, unless KEEP=1.
  if [ "${KEEP:-0}" != 1 ]; then
    trap 'exit 130' INT; trap 'exit 143' TERM; trap 'exit 129' HUP
    # Results first: a gate FAIL or the deadline must not cost the rows already measured.
    trap 'rc=$?; trap - EXIT; exec >>"'"$LOG"'" 2>&1; if [ -f "'"$STATE"'/hosts.env" ]; then log "fetching results (exit $rc)"; "$0" fetch-results || true; fi; log "tearing down (exit $rc)"; "$0" teardown || echo "!! TEARDOWN FAILED: run $0 teardown, then az group show -n '"$GROUP"'" >&2; exit $rc' EXIT
  fi
  FRESH_ONLY=1 cmd_provision
  BASELINE_REF='' cmd_build
  cmd_build_baseline
  cmd_gate smoke
  # A failing gate exits here with its own status; the trap above fetches and then tears down.
  cmd_gate
  [ "${KEEP:-0}" != 1 ] || "$0" fetch-results
}

cmd_status() {
  need az; need_subscription
  if [ "$(az group exists -n "$GROUP")" = true ]; then
    az vm list -g "$GROUP" -d --query '[].{name:name,size:hardwareProfile.vmSize,state:powerState,ip:publicIps}' -o table
    echo "group $GROUP exists; delete it with: $0 teardown"
  else
    echo "group $GROUP does not exist"
  fi
  [ ! -f "$STATE/deadline" ] || echo "hard limit at $(date -u -r "$(cat "$STATE/deadline")" +%FT%TZ 2>/dev/null || date -u -d "@$(cat "$STATE/deadline")" +%FT%TZ)"
  [ ! -d "$STATE/runs" ] || { echo "runs:"; ls -1 "$STATE/runs"; }
  [ ! -d "$STATE/gate" ] || { echo "gate runs:"; ls -1 "$STATE/gate"; }
}

cmd_ssh() {
  local b=${1:?box 1-3}; shift
  load_hosts
  ssh_box "$b" "$@"
}

case "$sub" in
  provision) cmd_provision ;;
  build) cmd_build ;;
  build-baseline) cmd_build_baseline ;;
  gate) cmd_gate full ;;
  gate-smoke) cmd_gate smoke ;;
  smoke) cmd_smoke ;;
  run) cmd_run ;;
  fetch-results) cmd_fetch_results ;;
  teardown) cmd_teardown ;;
  all) cmd_all ;;
  status) cmd_status ;;
  ssh) cmd_ssh "$@" ;;
  run-limited) cmd_run_limited "$@" ;;
  cost) print_cost ;;
esac
