#!/usr/bin/env bash
# Runs the release performance A/B (.github/workflows/gate-perf.yml) on one quiet GCP VM
# with the same rules: the round loop is scripts/ci/gate-perf-rounds.sh, the cell table and
# input checks are the workflow's own Plan step, the baseline patches are
# scripts/ci/gate-baseline-patch.sh. See "The dedicated runner" in docs/release-gate.md.
#
# The VM comes from felix-build-box-image-20261113 (Rust toolchain, old cargo cache) and has
# no internet: org policy forbids external IPs and there is no NAT. So crates travel as
# vendored sources and the VM builds with --offline. Needs jq and python3 on the image.
#
#   gate-perf-vm.sh prepare [head ref]   local: export the head tree (default HEAD) and the
#                                        baseline tag, patch the baseline, cargo vendor both,
#                                        write two tarballs under $GATE_VM_OUT
#   gate-perf-vm.sh plan                 local, no cloud: print the cells and rounds `start` would run
#   gate-perf-vm.sh start                create the VM, copy the tarballs, build both sides
#                                        offline, run the rounds in the background
#   gate-perf-vm.sh status               phase, rows so far, tail of the driver log
#   gate-perf-vm.sh fetch [dir]          copy results and logs back, then run gate_perf.py compare
#   gate-perf-vm.sh teardown             delete the VM and its disk, then list what is left
#
# Inputs by environment, named as in the workflow: BASELINE (default v0.7.3), CELLS (empty
# runs the default cells), ROUNDS (ladder, 6, 12 or 24; default ladder), SECONDS_PER_TRIAL
# (30), BASELINE_ENGINE, HEAD_ENV, IN_FLIGHT, CLUSTER (on). VM: GATE_VM_NAME, GATE_VM_ZONE,
# GATE_VM_MACHINE, GATE_VM_IMAGE, GATE_VM_IMAGE_PROJECT, GATE_VM_DISK_GB. GATE_VM_OUT is the
# local work dir (default /Volumes/External/tmp/gate-perf-vm).
#
# The VM carries a 12 h max run duration with termination action DELETE, so a forgotten VM
# deletes itself. Nothing is sent to it that the build needs from the internet.
set -euo pipefail

cd "$(dirname "$0")/../.."
root=$(pwd)

NAME="${GATE_VM_NAME:-felix-gate-perf}"
ZONE="${GATE_VM_ZONE:-us-central1-a}"
MACHINE="${GATE_VM_MACHINE:-c2d-standard-16}"
IMAGE="${GATE_VM_IMAGE:-felix-build-box-image-20261113}"
DISK_GB="${GATE_VM_DISK_GB:-200}"
OUT="${GATE_VM_OUT:-/Volumes/External/tmp/gate-perf-vm}"
BASELINE="${BASELINE:-v0.7.3}"
LABEL="felix=gate-perf"

# IAP ssh drops now and then (exit 255), so retry.
vm() {
  local rc i
  for i in 1 2 3 4 5 6 7 8; do
    rc=0
    gcloud compute ssh "$NAME" --zone="$ZONE" --tunnel-through-iap --quiet --command "$1" || rc=$?
    [ "$rc" -ne 255 ] && return "$rc"
    sleep 15
  done
  return 255
}

scp_retry() {
  local rc i
  for i in 1 2 3 4 5 6 7 8; do
    rc=0
    gcloud compute scp --zone="$ZONE" --tunnel-through-iap --quiet "$@" || rc=$?
    [ "$rc" -ne 255 ] && return "$rc"
    sleep 15
  done
  return 255
}

# Vendors one exported tree: sources under .vendor (the repo already has a vendor/), and a
# .cargo/config.toml that reads them and never touches the network.
vendor_tree() {
  local dir=$1 snippet
  snippet=$(cd "$dir" && cargo vendor --locked .vendor)
  mkdir -p "$dir/.cargo"
  {
    [ ! -f "$dir/.cargo/config.toml" ] || { cat "$dir/.cargo/config.toml"; echo; }
    echo "# Added by gate-perf-vm.sh prepare."
    echo "$snippet"
    printf '\n[net]\noffline = true\n'
  } > "$dir/.cargo/config.toml.new"
  mv "$dir/.cargo/config.toml.new" "$dir/.cargo/config.toml"
}

prepare() {
  local head_ref=${1:-HEAD} head_rev base_rev
  head_rev=$(git rev-parse --verify "$head_ref^{commit}")
  base_rev=$(git rev-parse --verify "refs/tags/$BASELINE^{commit}" 2>/dev/null || git rev-parse --verify "$BASELINE^{commit}")
  rm -rf "$OUT/head" "$OUT/baseline"
  mkdir -p "$OUT/head" "$OUT/baseline"
  git archive "$head_rev" | tar -x -C "$OUT/head"
  git archive "$base_rev" | tar -x -C "$OUT/baseline"
  # The patches come from the head tree, as in the workflow.
  "$OUT/head/scripts/ci/gate-baseline-patch.sh" "$OUT/baseline"
  vendor_tree "$OUT/head"
  vendor_tree "$OUT/baseline"
  printf 'head=%s\nbaseline=%s\nbaseline_ref=%s\n' "$head_rev" "$base_rev" "$BASELINE" > "$OUT/PREPARED"
  tar -czf "$OUT/gate-head.tar.gz" -C "$OUT/head" .
  tar -czf "$OUT/gate-baseline.tar.gz" -C "$OUT/baseline" .
  echo "prepared head $(git rev-parse --short "$head_rev") and $BASELINE ($(git rev-parse --short "$base_rev")):"
  ls -lh "$OUT"/gate-*.tar.gz
}

# Runs the workflow's own Plan step on this machine, so the cell table, the named-only cells
# and every input check are the workflow's. Prints specs, targets, cells and head_env.
plan() {
  local wf=$OUT/head/.github/workflows/gate-perf.yml script outputs
  script=$(mktemp "${TMPDIR:-/tmp}/gate-plan.XXXXXX")
  outputs=$(mktemp "${TMPDIR:-/tmp}/gate-plan-out.XXXXXX")
  awk '
    /^      - name: Plan$/ { plan = 1; next }
    plan && /^        run: \|$/ { run = 1; next }
    run && /^ {0,9}[^ ]/ { exit }
    run { sub(/^          /, ""); print }
  ' "$wf" > "$script"
  [ -s "$script" ] || { echo "could not read the Plan step from $wf" >&2; exit 1; }
  env BASELINE="$BASELINE" SECONDS_PER_TRIAL="${SECONDS_PER_TRIAL:-30}" CELLS="${CELLS:-}" \
    ROUNDS="${ROUNDS:-ladder}" BASELINE_ENGINE="${BASELINE_ENGINE:-}" HEAD_ENV="${HEAD_ENV:-}" \
    IN_FLIGHT="${IN_FLIGHT:-}" PARALLEL=false CLUSTER="${CLUSTER:-on}" \
    GITHUB_OUTPUT="$outputs" GITHUB_STEP_SUMMARY=/dev/null bash -e "$script" >&2
  cat "$outputs"
  rm -f "$script" "$outputs"
}

start() {
  [ -f "$OUT/gate-head.tar.gz" ] && [ -f "$OUT/gate-baseline.tar.gz" ] || { echo "run prepare first" >&2; exit 1; }
  local planned specs targets cells head_env
  planned=$(plan)
  specs=$(sed -n 's/^specs=//p' <<<"$planned"); targets=$(sed -n 's/^targets=//p' <<<"$planned")
  cells=$(sed -n 's/^cells=//p' <<<"$planned"); head_env=$(sed -n 's/^head_env=//p' <<<"$planned")
  echo "account: $(gcloud config get-value account 2>/dev/null), project: $(gcloud config get-value project 2>/dev/null)"
  if [ -n "$(gcloud compute instances list --filter="labels.felix=gate-perf" --format='value(name)')" ]; then
    echo "a gate-perf VM already exists; run teardown first" >&2
    exit 1
  fi
  # The driver runs on the VM: build both sides offline, as the workflow's build step does,
  # then the shared round loop. It records EXIT so status can tell done from failed.
  {
    echo '#!/usr/bin/env bash'
    echo 'set -euo pipefail'
    echo 'cd ~/gate'
    echo '. ./gate.env'
    echo 'phase() { echo "$1" > PHASE; echo "== $1 $(date -u +%H:%M:%S)"; }'
    echo 'trap '"'"'rc=$?; echo $rc > EXIT; phase "exited $rc"'"'"' EXIT'
    cat <<'DRIVER'
phase checking-tools
for tool in jq python3 cargo git; do command -v "$tool" >/dev/null || { echo "missing on the VM: $tool"; exit 1; }; done
for tree in baseline head; do (cd $tree && echo "$tree: $(cargo --version) $(rustc --version)"); done
phase building
cp_bin=()
[[ " $CELL_SPECS " != *:cache:* && " $CELL_SPECS " != *:standalone:* ]] || cp_bin=(-p felix-controlplane-service --bin felix-controlplane)
(cd baseline && CARGO_TARGET_DIR=$HOME/target-baseline cargo build --locked --offline --release \
  -p felix-broker-service --bin felix-broker -p felix-cluster --bin felix-cluster -p felix-loadgen --bin felix-loadgen ${cp_bin[@]+"${cp_bin[@]}"})
(cd head && CARGO_TARGET_DIR=$HOME/target-head cargo build --locked --offline --release \
  -p felix-broker-service --bin felix-broker -p felix-cluster --bin felix-cluster -p felix-loadgen --bin felix-loadgen ${cp_bin[@]+"${cp_bin[@]}"})
rm -rf "$GATE_DIR"; mkdir -p "$GATE_DIR/baseline" "$GATE_DIR/head"
for side in baseline head; do
  cp "$HOME/target-$side/release/felix-cluster" "$HOME/target-$side/release/felix-loadgen" "$HOME/target-$side/release/felix-broker" "$GATE_DIR/$side/"
  [ ${#cp_bin[@]} -eq 0 ] || cp "$HOME/target-$side/release/felix-controlplane" "$GATE_DIR/$side/"
  cut -c1-9 "$side.rev" > "$GATE_DIR/$side/loadgen.version"
done
phase running
head/scripts/ci/gate-perf-rounds.sh
phase done
DRIVER
  } > "$OUT/run-gate.sh"
  {
    printf 'export GATE_DIR=$HOME/gate/run UP_LOG_DIR=$HOME/gate/run/up-logs CAPTURE_DIR=\n'
    printf 'export CARGO_NET_OFFLINE=true FELIX_DURABLE_FSYNC_MODE=periodic FELIX_DURABLE_FSYNC_INTERVAL_MS=250\n'
    printf 'export BASELINE=%q SECONDS_PER_TRIAL=%q CELL_SPECS=%q TARGETS=%q\n' "$BASELINE" "${SECONDS_PER_TRIAL:-30}" "$specs" "$targets"
    printf 'export BASELINE_ENGINE=%q HEAD_ENV=%q IN_FLIGHT=%q CLUSTER=%q\n' "${BASELINE_ENGINE:-}" "$head_env" "${IN_FLIGHT:-}" "${CLUSTER:-on}"
    [ -z "${GATE_VM_TOOLCHAIN:-}" ] || printf 'export RUSTUP_TOOLCHAIN=%q\n' "$GATE_VM_TOOLCHAIN"
  } > "$OUT/gate.env"
  printf 'baseline_ref=%s\ncells=%s\n' "$BASELINE" "$cells" > "$OUT/run-meta.env"
  sed -n 's/^head=//p' "$OUT/PREPARED" > "$OUT/head.rev"
  sed -n 's/^baseline=//p' "$OUT/PREPARED" > "$OUT/baseline.rev"

  local image_args=(--image="$IMAGE")
  [ -z "${GATE_VM_IMAGE_PROJECT:-}" ] || image_args+=(--image-project="$GATE_VM_IMAGE_PROJECT")
  gcloud compute instances create "$NAME" --zone="$ZONE" --machine-type="$MACHINE" \
    --provisioning-model=STANDARD --no-address --max-run-duration=12h --instance-termination-action=DELETE \
    "${image_args[@]}" --boot-disk-size="${DISK_GB}GB" --boot-disk-type=pd-ssd --labels="$LABEL"
  for _ in 1 2 3 4 5 6 7 8 9 10; do vm true && break; sleep 20; done
  scp_retry "$OUT/gate-head.tar.gz" "$OUT/gate-baseline.tar.gz" "$OUT/run-gate.sh" "$OUT/gate.env" \
    "$OUT/head.rev" "$OUT/baseline.rev" "$NAME:"
  vm "set -e
    rm -rf gate && mkdir -p gate/head gate/baseline
    tar xzf gate-head.tar.gz -C gate/head && tar xzf gate-baseline.tar.gz -C gate/baseline
    mv gate.env run-gate.sh gate/ && mv head.rev gate/head.rev && mv baseline.rev gate/baseline.rev
    cd gate && chmod +x run-gate.sh
    setsid nohup ./run-gate.sh > driver.log 2>&1 < /dev/null &
    echo started"
  echo "started on $NAME (cells: $cells; rounds: $targets); poll with: $0 status"
}

status() {
  vm 'cd ~/gate 2>/dev/null || { echo "no run directory yet"; exit 0; }
    echo "phase: $(cat PHASE 2>/dev/null || echo unknown); exit: $(cat EXIT 2>/dev/null || echo running)"
    echo "rows: $(wc -l < run/results.jsonl 2>/dev/null || echo 0)"
    echo; tail -n 15 driver.log'
}

fetch() {
  local dir=${1:-$OUT/results} allow=
  mkdir -p "$dir"
  vm 'cd ~/gate && tar czf logs.tgz driver.log run/up-logs 2>/dev/null || tar czf logs.tgz driver.log'
  scp_retry "$NAME:gate/run/results.jsonl" "$NAME:gate/logs.tgz" "$NAME:gate/driver.log" "$dir/"
  # shellcheck disable=SC1091
  . "$OUT/run-meta.env"
  case "$baseline_ref" in v0.7.*) allow=--single-node-allowance ;; esac
  python3 scripts/ci/gate_perf.py compare "$dir/results.jsonl" --aa $allow --expect-cells "$cells" --json "$dir/verdict.json" \
    | tee "$dir/verdict.md"
}

teardown() {
  gcloud compute instances delete "$NAME" --zone="$ZONE" --delete-disks=all --quiet || true
  echo "instances:"; gcloud compute instances list --format='table(name,zone.basename(),status,labels)'
  echo "disks:"; gcloud compute disks list --format='table(name,zone.basename(),sizeGb,users)'
  echo "routers:"; gcloud compute routers list --format='table(name,region.basename())'
  echo "addresses:"; gcloud compute addresses list --format='table(name,address,status)'
  local left
  left="$(gcloud compute instances list --filter="labels.felix=gate-perf OR name=$NAME" --format='value(name)')
$(gcloud compute disks list --filter="name~^$NAME" --format='value(name)')"
  if [ -n "${left//[[:space:]]/}" ]; then
    echo "still present: $left" >&2
    exit 1
  fi
  echo "no gate-perf instance or disk remains"
}

case "${1:-}" in
  prepare) shift; prepare "$@" ;;
  plan) plan ;;
  start) start ;;
  status) status ;;
  fetch) shift; fetch "$@" ;;
  teardown) teardown ;;
  *)
    sed -n 2,23p "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
    ;;
esac
