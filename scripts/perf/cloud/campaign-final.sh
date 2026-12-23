#!/usr/bin/env bash
# Final v0.6.0 perf campaign. One L8as_v4 broker on local NVMe RAID0, four
# D4as_v5 generators, MTU 3900, TLS, a pinned main build at product defaults.
#
#   SESSION=<name> BUILD_SHA=<40-char main sha> ./campaign-final.sh --dry-run
#   SESSION=<name> BUILD_SHA=<sha> nohup ./campaign-final.sh &    # re-running resumes
#
# --dry-run prints every cell, the estimated runtime and the cost, and touches
# no VM. A live run starts and repairs the (deallocated) session, runs the
# preflight, and deallocates the VMs when it ends, however it ends. campaign-lib.sh has the
# spend stop and the stop time that Azure itself holds.
#
# Order: setup, the smoke cells and the baseline pairs, stage 0 (gate), main-matrix headline cells, latency, NATS, the
# rest of the matrix, sweeps.
#   s0   BUILD_SHA broker against the preview.9 broker (P9_SHA), same client and
#        loadgen (BUILD_SHA) for both, on the headline cells, 2 trials
#        interleaved. A cell more than GATE_PCT (3) percent slower than preview.9
#        (median of trials) logs "FAIL stage0", deallocates and exits.
#   s0b  mem 4 KiB b64 fire-and-forget with the original loadgen (OLD_LOADGEN, no
#        --shards, built side by side as felix-loadgen.old) against the current
#        one; not a gate. One profiled cell on the
#        frame-pointer build.
#   df   shipped defaults, 2 trials: ACK_ON_COMMIT off, PUB_INGRESS_WAIT unset, io_uring off.
#        Durable 4 KiB b64 and 256 B b1 acked, one-in-flight durable 256 B, and mem 4 KiB
#        b64 fire-and-forget under overload with the ingress shed count. Cells are defaults-*.
#   m1   the headline cells to HEAD_TRIALS (3): mem 4 KiB b64 ff, mem 256 B b1
#        acked, durable 4 KiB b64 acked.
#   lat  one-in-flight pubsub latency (on_commit, periodic, in-memory; 256 B and
#        4 KiB; 3 trials) and a latency-vs-load curve (in flight 1/4/16 per
#        publisher; 64 is the matrix cell) for mem and on_commit, 256 B and 4 KiB,
#        acked b1, 2 trials.
#   net  NATS: install if missing, stream-count tune once, then interleaved
#        Felix-vs-NATS pairings (nats/interleave.sh) and latency pairings
#        (nats/nats-latency.sh). NATS at its tuned best, Felix at product defaults.
#   m2   the rest of the matrix: mem and on_commit x 256/4096/65536 B x batch
#        1/64 x acked (64 in flight)/fire-and-forget, spread keys; plus plain
#        keys for mem 256 B b1/b64 acked. 2 trials.
#   smoke, pair  with BASELINE_REF set: that build against BUILD_SHA, each with its own loadgen
#        and control plane, on wiped data after each switch (fire-and-forget, acked and durable
#        64-batch cells, one-in-flight latency, shipped-defaults durable cells), 2 trials. Every
#        Felix cell name then starts with its version, v062-* or v080-*. SMOKE_ONLY=1 stops
#        after the smoke cells and their PASS/FAIL check.
#   sw   listener sweep (FELIX_QUIC_LISTENERS 1/2/4/8) and the receive-window
#        check (default vs 32/64 MiB) on mem 4 KiB b64 fire-and-forget, 2 trials.
#
# Main-campaign overrides (the durability profile; everything else is the product default):
#   broker  FELIX_QUIC_LISTENERS=4 (what an unset value derives on 8 cores),
#           FELIX_DURABLE_FSYNC_MODE=on_commit (periodic for the periodic latency
#           cells), FELIX_ACK_ON_COMMIT=1 and FELIX_PUB_INGRESS_WAIT=1 (the
#           durability profile, set explicitly), and from lib.sh:
#           FELIX_STORAGE_IO_URING=1,
#           FELIX_IO_RUNTIME_THREADS=0, UDP buffers 24 MiB,
#           FELIX_MTU_UPPER_BOUND=3872 (NIC MTU is 3900).
#   client  UDP buffers 24 MiB and FELIX_MTU_UPPER_BOUND=3872. No connection
#           pool, ack-eliciting threshold or shard-stream override.
#   sweeps  the listener arms set FELIX_QUIC_LISTENERS; 8 listeners also set
#           FELIX_PUB_CONN_POOL=8 (one connection per port). The window arms set
#           FELIX_BROKER_PUB_{CONN,STREAM}_RECV_WINDOW.
#   Differs from the product default: ACK_ON_COMMIT, PUB_INGRESS_WAIT, STORAGE_IO_URING.
#   FELIX_ACK_ON_COMMIT is a broker-wide policy: every acked publish is answered after the
#   write, whatever the client offered (the client's FEATURE_ACK_ON_COMMIT is the
#   per-connection form of the same thing; the loadgen does not offer it).
#
# PAGE_ONLY=1 replaces the plan with two trials of every figure on the website, and the pairs.
# PAGE_CORE=1 cuts that to batch 64 at 256 B and 4 KiB, in memory and durable: the two arms, and
# each shape beside NATS.
#
# PAUSE_ONLY=1 replaces it with PAUSE_TRIALS (2) of each durable shape that has paused mid-run, on
# BUILD_SHA alone, and records what the broker's blocked threads and the disks were doing
# (remote/stall-watch.py). summary.md has it under "Mid-run pauses". The first cell is also the smoke
# check: the rest are not paid for unless it brought that record home.
#
# The plan is trimmed to fit MAX_HOURS (18), in this order: 64 KiB b1 cells,
# plain-key b64, listeners 1 and 8, window 64 MiB and, if that is still over,
# the 4-in-flight arm of the latency curve, then the second sweep trial and the third one-in-flight latency trial. The level is chosen on the
# full plan, saved in the results dir and reused on resume (TRIM=n overrides).
set -uo pipefail
[ "${CLOUD:-azure}" = azure ] || { echo "!! this campaign driver is Azure-only (CLOUD=${CLOUD})" >&2; exit 1; }

self="$(cd "$(dirname "$0")" && pwd)"
if [ -f "${self}/lib.sh" ]; then here="${self}"; else here="$(cd "${self}/../.." && pwd)"; fi
logs_dir="${here}/sessions/logs"
mkdir -p "${logs_dir}"
PLOG="${logs_dir}/final-campaign.log"     # progress: one line per step and finished cell
RUNOUT="${logs_dir}/final-campaign.out"   # full harness output

dry=0
FORCE="${FORCE:-0}"
TRIM_ARG=""
for a in "$@"; do
  case "${a}" in
    --dry-run) dry=1 ;;
    --force) FORCE=1 ;;
    --trim=*) TRIM_ARG="${a#--trim=}" ;;
    *) echo "usage: $0 [--dry-run] [--force] [--trim=0..11]" >&2; exit 2 ;;
  esac
done

# A sleeping laptop stops the run; re-exec under caffeinate on macOS.
if [ "${dry}" = 0 ] && [ -z "${CAMP_CAFFEINATED:-}" ] && command -v caffeinate >/dev/null 2>&1; then
  CAMP_CAFFEINATED=1 exec caffeinate -dimsu "$0" "$@"
fi

: "${SESSION:=<session>}"
: "${BUILD_SHA:=<BUILD_SHA>}"
: "${P9_SHA:=71960125bd9a9dee61115a7553f21342a1d136d1}"      # v0.6.0-preview.9
: "${OLD_LOADGEN:=13b6003e548cf5fd7f9c62813549e36577b5a261}" # the original loadgen (#900)
: "${RELEASE_SHA:=}"     # set to run the pair step: this release against BUILD_SHA
: "${PAGE_ONLY:=0}"      # 1: only what the website shows, two trials each
: "${PAGE_CORE:=0}"      # 1: only the shapes that back the page's main figures
: "${PAUSE_ONLY:=0}"     # 1: only the shapes that have paused mid-run
: "${SMOKE_ONLY:=0}"     # 1: stop after the smoke check
: "${BASELINE_REF:=}"    # a tag or ref (say v0.6.2) resolved to RELEASE_SHA: a paired baseline arm on the same VMs
: "${SKIP_GATE:=0}"      # 1 drops stage 0 (s0, s0b, profile) and the preview.9 and old-loadgen builds
: "${SKIP_DF:=0}"        # 1 drops the shipped-defaults stage
: "${SKIP_SW:=0}"        # 1 drops the listener and receive-window sweeps
: "${RAB_ONLY_HEADLINE:=0}" # 1 keeps only the three headline shapes and the latency cells in the paired arm
: "${SKIP_NATS_LAT:=0}"  # 1 drops the NATS latency block
if [ "${PAGE_CORE}" = 1 ]; then PAGE_ONLY=1; : "${AB_PAIRS:=dur-a64 inmem-b64}"; fi
if [ "${PAGE_ONLY}" = 1 ]; then SKIP_GATE=1; SKIP_DF=1; SKIP_SW=1; SKIP_NATS_LAT=1; SKIP_NATS_TUNE=1; fi
if [ "${PAUSE_ONLY}" = 1 ]; then
  [ "${PAGE_ONLY}${BASELINE_REF}${RELEASE_SHA}" = 0 ] \
    || { echo "!! PAUSE_ONLY runs BUILD_SHA alone; unset PAGE_ONLY, BASELINE_REF and RELEASE_SHA" >&2; exit 2; }
  SKIP_GATE=1
  : "${PAUSE_TRIALS:=2}" "${CELL_SECS:=300}"
  # The first pause came after 312 GB of durable cells, so new drives are written to before the
  # first cell. 0 leaves that out.
  : "${PREWRITE_GB:=350}"
  # One run-command call holds a whole cell, and RUNCMD_TIMEOUT ends it.
  [ "${CELL_SECS}" -le 600 ] || { echo "!! CELL_SECS=${CELL_SECS}: 600 at most" >&2; exit 2; }
  # As measured in the run that paused: 6.3 minutes around a durable cell's load with its new
  # stream, setup with nothing to build, and provisioning. The drives take about 1.4 GB/s.
  : "${MIN_ING_X10:=$(( 63 + CELL_SECS / 6 ))}" "${FRESH_X10:=0}" "${SETUP_MIN:=25}" "${PROVISION_MIN:=30}" "${MAX_HOURS:=3}"
  PREWRITE_X10=$(( PREWRITE_GB == 0 ? 0 : 15 + PREWRITE_GB * 10 / 84 ))
  # The build that paused does not count appends (NO_APPEND_COUNTER_REFS in cells.sh).
  : "${NO_APPEND_COUNTER_REFS:=be0c1bad2}"
  export NO_APPEND_COUNTER_REFS STALL_WATCH=1 EXPECT_BUILD="${BUILD_SHA}"
  # No rate is published from these, and the pauses were seen with every packet on one listener.
  : "${LISTENER_REPORT_ONLY:=all}"
  export LISTENER_REPORT_ONLY CELL_CLIENT_MODE=cluster
fi
: "${BASELINE_CLIENT:=plain}" # the baseline arm's ingest clients, the default of a v0.6 or v0.7 loadgen
: "${SKIP_NATS_TUNE:=0}" # 1 drops the NATS stream-count tune; the pairings use KEYS streams
: "${PER:=16}"            # publishers per generator
: "${KEYS:=48}"
: "${NGEN:=4}"
: "${CELL_SECS:=90}"
: "${SMOKE_SECS:=30}"
: "${INFLIGHT:=64}"
: "${GATE_TRIALS:=2}"
: "${GATE_PCT:=3}"
: "${HEAD_TRIALS:=3}"
: "${MAIN_TRIALS:=2}"
: "${LAT_TRIALS:=3}"
: "${CURVE_TRIALS:=2}"
: "${SW_TRIALS:=2}"
: "${LAT_WARMUP:=2000}"
: "${LAT_TOTAL:=20000}"
: "${STREAM_TUNE:=48 96 192}"
: "${AB_PAIRS:=dur-b1 dur-a64 inmem-b1 ff per-b64}"
: "${AB_PAYLOADS:=4096 256}"
: "${AB_TRIALS:=2}"
: "${LAT_PAIRS:=oncommit periodic inmem core}"
: "${LAT_PAYLOADS:=256 4096}"
: "${NATS_LAT_TRIALS:=2}"
: "${FIO_MIN:=1100}"
# Wall-clock minutes per cell, in tenths (run-command overhead dominates).
: "${MIN_ING_X10:=55}"
: "${MIN_LAT_X10:=40}"
: "${SETUP_MIN:=90}"     # start, repair, preflight, and builds that are missing
: "${NATS_INSTALL_MIN:=25}"
: "${RESTART_X10:=20}"      # a broker restart for a ref or env change (stop, activate, start, ready, settle)
: "${LGSWAP_X10:=10}"       # swapping the old/new loadgen on the generators
: "${GATE_RETRY_ALLOW:=2}"  # gate cells allowed one rerun
[ "${SKIP_GATE}" != 1 ] || GATE_RETRY_ALLOW=0
: "${SWITCH_X10:=150}"      # baseline arm: one switch (wipe, reseed, finalize, checks)
# Recreating the durable stream before a cell. Only counted for a comparison: the full plan's trim
# levels were chosen without it.
: "${FRESH_X10:=$([ -n "${BASELINE_REF}${RELEASE_SHA}" ] && echo 15 || echo 0)}"
: "${MAX_HOURS:=18}"
: "${TRIM_FORCE:=}"
: "${PRICE_PER_HOUR:=1.55}"

# The durability profile, set explicitly on the broker for every main-campaign cell:
# durable acks follow the commit, and fire-and-forget waits for ingress room instead of shedding.
DUR_PROFILE="FELIX_ACK_ON_COMMIT=1 FELIX_PUB_INGRESS_WAIT=1"
BASE_B="FELIX_QUIC_LISTENERS=4 FELIX_DURABLE_FSYNC_MODE=on_commit ${DUR_PROFILE}"
# The shipped-defaults stage: ack-on-commit off, ingress wait unset, io_uring off. lib.sh writes all
# three into overrides.env, so ACK_ON_COMMIT and IO_URING are set to 0 (the product default) and
# INGRESS_WAIT is left out.
DEFAULTS_B="FELIX_QUIC_LISTENERS=4 FELIX_DURABLE_FSYNC_MODE=on_commit FELIX_ACK_ON_COMMIT=0 FELIX_STORAGE_IO_URING=0"
CLIENT_B="FELIX_UDP_RECV_BUFFER=25165824 FELIX_UDP_SEND_BUFFER=25165824 FELIX_MTU_UPPER_BOUND=3872"
OUT="${OUT:-${here}/sessions/${SESSION}-$([ "${PAUSE_ONLY}" = 1 ] && echo pause || echo final)-results}"
# shellcheck source=campaign-lib.sh
source "${here}/campaign-lib.sh"

# ------------------------------------------------------------------ the plan
# Entry: name|step|kind|ref|benv|cenv|loadgen|stream|payload|batch|inflight|shards|gens|check-listeners
#   kind ingest|lat|block; loadgen new, old or an arm; inflight ff or a count; shards 48, 1 or none.
PSTEP=(); PSPEC=()
PLANNED=" "
# add: with a baseline, a cell that names no version is BUILD_SHA's. A cell planned twice runs once.
add() {
  local name="$1"
  if [ -n "${RELEASE_SHA}" ] && [ "$3" != block ]; then
    case "${name}" in "${NEW_ARM}"-*|"${BASE_ARM}"-*) ;; *) name="${NEW_ARM}-${name}" ;; esac
  fi
  case "${PLANNED}" in *" ${name} "*) return 0 ;; esac
  PLANNED="${PLANNED}${name} "
  PSTEP+=("$2")
  PSPEC+=("${name}|$2|$3|$4|$5|$6|$7|$8|$9|${10}|${11}|${12}|${13}|${14:-0}")
}
stream_of() { [ "$1" = dur ] && echo perf-durable || echo perf; }
flname() { [ "$1" = ff ] && echo ff || echo ack; }

# ing <name> <step> <ref> <benv> <cenv> <loadgen> <mem|dur> <payload> <batch> <ff|inflight> <spread|plain|none> [check]
ing() {
  local shards=48
  [ "${11}" = plain ] && shards=1
  [ "${11}" = none ] && shards=none
  add "$1" "$2" ingest "$3" "$4" "$5" "$6" "$(stream_of "$7")" "$8" "$9" "${10}" "${shards}" "${NGEN}" "${12:-0}"
}
shape_label() { printf '%s-p%s-b%s-%s-%s' "$1" "$2" "$3" "$(flname "$4")" "$5"; }

# The headline cells; m1 runs them to HEAD_TRIALS and m2 skips them.
is_headline() {   # m p b fl k
  case "$1 $2 $3 $4 $5" in
    "mem 4096 64 ff spread"|"mem 256 1 ack spread"|"dur 4096 64 ack spread") return 0 ;;
  esac
  return 1
}
# The gate shapes: m p b fl k.
GATE_SHAPES=("mem 256 1 ack spread" "mem 256 64 ack spread" "mem 256 1 ack plain" "mem 256 64 ack plain"
             "mem 4096 64 ff spread" "dur 4096 64 ack spread")

# BASELINE_REF becomes the pair step's RELEASE_SHA. The ref must be a 40-char sha or resolvable in
# this checkout (git only; nothing touches a VM).
if [ -n "${BASELINE_REF}" ] && [ -z "${RELEASE_SHA}" ]; then
  if [[ "${BASELINE_REF}" =~ ^[0-9a-f]{40}$ ]]; then RELEASE_SHA="${BASELINE_REF}"
  elif RELEASE_SHA="$(git -C "${here}" rev-parse --verify -q "${BASELINE_REF}^{commit}")"; then :
  elif [ "${dry}" = 1 ]; then RELEASE_SHA="$(printf '%040d' 0)"; echo "note: BASELINE_REF ${BASELINE_REF} not resolvable here; dry run uses a placeholder sha" >&2
  else echo "!! BASELINE_REF ${BASELINE_REF} does not resolve in this checkout" >&2; exit 2; fi
fi

# The baseline arm uses the cluster campaign's switching and checks.
BASELINE_SHA="${RELEASE_SHA}"
BASELINE_LOADGEN_SHA="${RELEASE_SHA}"
LOADGEN_SHA="${BUILD_SHA}"
ARM_DIR="${OUT}/final"
NBROKERS=1
PLACEMENT_PAUSED=0
# shellcheck source=rf3-baseline.sh
source "${here}/rf3-baseline.sh"
# Each arm publishes the way its own release's load generator does by default.
arm_client_mode() { if [ "$1" = "${BASE_ARM}" ]; then echo "${BASELINE_CLIENT}"; else echo cluster; fi; }
LG_NEW=new   # the generators' copy of BUILD_SHA's loadgen
[ -z "${RELEASE_SHA}" ] || LG_NEW="${NEW_ARM}"

TRIM=0
OVER=0
trim_has() { [ "${TRIM}" -ge "$1" ]; }

AB_PAIRS_FULL="${AB_PAIRS}"
# Shapes and one-in-flight cells of the pair step: m p b fl k, and stream p.
PAIR_SHAPES=("dur 4096 64 ack spread" "mem 4096 64 ff spread" "mem 256 1 ack spread"
             "mem 4096 64 ack spread" "mem 65536 64 ff spread" "mem 256 64 ff spread")
PAIR_LAT=("oncommit 256" "oncommit 4096" "inmem 256")
PAGE_PAIR_SHAPES=("dur 4096 64 ack spread" "mem 4096 64 ack spread" "mem 256 64 ack spread" "mem 256 1 ack spread")
if [ "${PAGE_CORE}" = 1 ]; then
  PAIR_LAT=()
  PAGE_PAIR_SHAPES=("dur 4096 64 ack spread" "mem 4096 64 ack spread" "dur 256 64 ack spread" "mem 256 64 ack spread")
fi
PAGE_SHAPES=("mem 256 1" "mem 256 64" "mem 4096 1" "mem 4096 64" "mem 65536 64"
             "dur 256 1" "dur 256 64" "dur 4096 1" "dur 4096 64" "dur 65536 64")

# l1 <arm> <step> <stream> <payload> <trial>: one in flight.
l1() {
  local fs=on_commit st=perf-durable lg="${LG_NEW}"
  [ "$1" = "${BASE_ARM}" ] && lg="${BASE_ARM}"
  [ "$3" = periodic ] && fs=periodic
  [ "$3" = inmem ] && { fs=periodic; st=perf; }
  add "${1:+$1-}l1-$3-p$4-t$5" "$2" lat "$([ "${lg}" = "${BASE_ARM}" ] && echo "${RELEASE_SHA}" || echo "${BUILD_SHA}")" \
    "FELIX_QUIC_LISTENERS=4 FELIX_DURABLE_FSYNC_MODE=${fs} ${DUR_PROFILE}" "" "${lg}" "${st}" "$4" 1 ff none 1 0
}

# plan_pair: the release against BUILD_SHA. Each arm runs its own broker, control plane and
# loadgen, and a switch reseeds, so the arms alternate by trial: old new new old. The new arm's
# cells carry the names the later steps use, which then do not measure them again.
plan_pair() {
  local t s arm order lref lg shapes=("${PAIR_SHAPES[@]}")
  [ "${PAGE_ONLY}" = 0 ] || shapes=("${PAGE_PAIR_SHAPES[@]}")
  # Setup leaves the new arm up. No --shards: the loadgen takes the count from the broker.
  for arm in "${NEW_ARM}" "${BASE_ARM}"; do
    lref="$(arm_build "${arm}")"
    ing "${arm}-smoke-dur-p4096-b64" smoke "${lref}" "${BASE_B}" "" "${arm}" dur 4096 64 "${INFLIGHT}" none
    add "${arm}-smoke-lat-dur-p256" smoke lat "${lref}" "${BASE_B}" "" "${arm}" perf-durable 256 1 ff none 1 0
  done
  for t in 1 2; do
    order="${BASE_ARM} ${NEW_ARM}"; [ $((t % 2)) = 0 ] && order="${NEW_ARM} ${BASE_ARM}"
    for arm in ${order}; do
      lref="$(arm_build "${arm}")"; lg="${arm}"
      for s in "${shapes[@]}"; do
        # shellcheck disable=SC2086 # a shape is a list of words
        [ "${PAGE_ONLY}" = 0 ] && [ "${RAB_ONLY_HEADLINE}" = 1 ] && ! is_headline ${s} && [ "${s}" != "mem 4096 64 ack spread" ] && continue
        set -- ${s}
        ing "${arm}-m-$(shape_label "$1" "$2" "$3" "$4" "$5")-t${t}" pair "${lref}" "${BASE_B}" "" "${lg}" "$1" "$2" "$3" "$(fl_of "$4")" "$5"
      done
      for s in ${PAIR_LAT[@]+"${PAIR_LAT[@]}"}; do set -- ${s}; l1 "${arm}" pair "$1" "$2" "${t}"; done
      [ "${SKIP_DF}" = 1 ] && continue
      ing "${arm}-defaults-dur-p256-b1-ack-t${t}" pair "${lref}" "${DEFAULTS_B}" "" "${lg}" dur 256 1 "${INFLIGHT}" spread
      add "${arm}-defaults-lat-dur-p256-t${t}" pair lat "${lref}" "${DEFAULTS_B}" "" "${lg}" perf-durable 256 1 ff none 1 0
    done
  done
}

# plan_page: two trials of every figure on the website's performance page, and nothing else.
plan_page() {
  local t s m p f
  for t in $([ "${PAGE_CORE}" = 1 ] || echo 1 2); do
    for s in "${PAGE_SHAPES[@]}"; do
      set -- ${s}
      ing "m-$(shape_label "$1" "$2" "$3" ack spread)-t${t}" m2 "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" "$1" "$2" "$3" "${INFLIGHT}" spread
    done
    for m in mem dur; do for p in 256 4096; do for f in 1 16; do
      ing "lc-${m}-p${p}-f${f}-t${t}" lat "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" "${m}" "${p}" 1 "${f}" spread
    done; done; done
    for s in oncommit periodic inmem; do for p in 256 4096; do l1 "" lat "${s}" "${p}" "${t}"; done; done
  done
  add nats-install net block "" "" "" "" "" "" "" "" "" "" 0
  add nats-ab net block "" "" "" "" "" "" "" "" "" "" 0
}

# plan_pause: one of each shape per round. The one that paused in both its trials goes first, and
# from the second round follows a 256-byte durable cell, as it did then.
plan_pause() {
  local t
  for t in $(seq 1 "${PAUSE_TRIALS}"); do
    ing "lc-dur-p4096-f1-t${t}" "$([ "${t}" = 1 ] && echo smoke || echo pause)" "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" dur 4096 1 1 spread
    ing "m-dur-p4096-b64-ack-spread-t${t}" pause "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" dur 4096 64 "${INFLIGHT}" spread
    ing "m-dur-p256-b64-ack-spread-t${t}" pause "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" dur 256 64 "${INFLIGHT}" spread
  done
}

# pause_smoke_check: the first cell says what a pause would need said about it.
pause_smoke_check() {
  local out="${ARM_DIR}/smoke-check.txt"
  python3 -I "${here}/summarize.py" --stall-check "${OUT}/cells/lc-dur-p4096-f1-t1" > "${out}" 2>&1 || echo "FAIL see above" >> "${out}"
  while IFS= read -r line; do plog "smoke ${line}"; done < "${out}"
  ! grep -q '^FAIL' "${out}"
}

build_plan() {
  local t m p b f s pr n w order arm benv
  PSTEP=(); PSPEC=(); PLANNED=" "
  AB_PAIRS="${AB_PAIRS_FULL}"
  trim_has 9 && AB_PAIRS="$(printf '%s' "${AB_PAIRS_FULL}" | sed 's/per-b64//; s/  */ /g; s/^ //; s/ $//')"
  [ "${PAUSE_ONLY}" = 0 ] || { plan_pause; return; }
  [ -z "${RELEASE_SHA}" ] || plan_pair
  [ "${PAGE_ONLY}" = 0 ] || { plan_page; return; }
  # s0: BUILD_SHA broker vs preview.9 broker, same client; arms alternate by shape and trial.
  # seq 1 0 prints "1 0" on macOS, so skipping goes through a guard and not a zero trial count.
  if [ "${SKIP_GATE}" != 1 ]; then
  for t in $(seq 1 "${GATE_TRIALS}"); do
    for s in "${GATE_SHAPES[@]}"; do
      set -- ${s}
      order="new p9"; [ $((t % 2)) = 0 ] && order="p9 new"
      for arm in ${order}; do
        local ref="${BUILD_SHA}"; [ "${arm}" = p9 ] && ref="${P9_SHA}"
        ing "s0-${arm}-$(shape_label "$1" "$2" "$3" "$4" "$5")-t${t}" s0 "${ref}" "${BASE_B}" "" "${LG_NEW}" "$1" "$2" "$3" "$(fl_of "$4")" "$5"
      done
    done
  done
  # s0b: site headline (original loadgen vs current), then the profiled cell.
  for t in $(seq 1 "${GATE_TRIALS}"); do
    order="old cur"; [ $((t % 2)) = 0 ] && order="cur old"
    for arm in ${order}; do
      case "${arm}" in
        old) ing "s0b-old-mem-p4096-b64-ff-t${t}" s0b "${BUILD_SHA}" "${BASE_B}" "" old mem 4096 64 ff none ;;
        cur) ing "s0b-cur-mem-p4096-b64-ff-spread-t${t}" s0b "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" mem 4096 64 ff spread ;;
      esac
    done
  done
  ing "s0-profile-mem-p4096-b64-ff-spread" s0b "${BUILD_SHA}-fp" "${BASE_B}" "" "${LG_NEW}" mem 4096 64 ff spread
  fi
  # df: shipped defaults (ack-on-commit off, ingress wait unset, io_uring off), 2 trials.
  if [ "${SKIP_DF}" != 1 ]; then
  for t in $(seq 1 2); do
    ing "defaults-dur-p4096-b64-ack-t${t}" df "${BUILD_SHA}" "${DEFAULTS_B}" "" "${LG_NEW}" dur 4096 64 "${INFLIGHT}" spread
    ing "defaults-dur-p256-b1-ack-t${t}" df "${BUILD_SHA}" "${DEFAULTS_B}" "" "${LG_NEW}" dur 256 1 "${INFLIGHT}" spread
    trim_has 10 && [ "${t}" -gt 1 ] && continue   # the two throughput cells above keep both trials
    add "defaults-lat-dur-p256-t${t}" df lat "${BUILD_SHA}" "${DEFAULTS_B}" "" "${LG_NEW}" perf-durable 256 1 ff none 1 0
    ing "defaults-mem-p4096-b64-ff-t${t}" df "${BUILD_SHA}" "${DEFAULTS_B}" "" "${LG_NEW}" mem 4096 64 ff spread
  done
  fi
  # m1: headline cells to HEAD_TRIALS.
  for t in $(seq 1 "${HEAD_TRIALS}"); do
    for s in "mem 4096 64 ff spread" "mem 256 1 ack spread" "dur 4096 64 ack spread"; do
      set -- ${s}
      ing "m-$(shape_label "$1" "$2" "$3" "$4" "$5")-t${t}" m1 "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" "$1" "$2" "$3" "$(fl_of "$4")" "$5"
    done
  done
  # lat: one in flight, then the load curve.
  for t in $(seq 1 "${LAT_TRIALS}"); do
    trim_has 7 && [ "${t}" -gt 2 ] && continue
    for pr in oncommit periodic inmem; do for p in 256 4096; do l1 "" lat "${pr}" "${p}" "${t}"; done; done
  done
  for t in $(seq 1 "${CURVE_TRIALS}"); do
    for m in mem dur; do for p in 256 4096; do for f in 1 4 16; do
      trim_has 5 && [ "${f}" = 4 ] && continue
      trim_has 11 && [ "${p}" = 256 ] && [ "${t}" -gt 1 ] && continue
      ing "lc-${m}-p${p}-f${f}-t${t}" lat "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" "${m}" "${p}" 1 "${f}" spread
    done; done; done
  done
  # net: blocks run by their own scripts; one plan line each.
  add nats-install net block "" "" "" "" "" "" "" "" "" "" 0
  [ "${SKIP_NATS_TUNE}" = 1 ] || add nats-tune net block "" "" "" "" "" "" "" "" "" "" 0
  add nats-ab net block "" "" "" "" "" "" "" "" "" "" 0
  [ "${SKIP_NATS_LAT}" = 1 ] || add nats-lat net block "" "" "" "" "" "" "" "" "" "" 0
  # m2: everything but the headline cells.
  for t in $(seq 1 "${MAIN_TRIALS}"); do
    for m in mem dur; do for p in 256 4096 65536; do for b in 1 64; do for f in ff "${INFLIGHT}"; do
      trim_has 1 && [ "${p}" = 65536 ] && [ "${b}" = 1 ] && continue
      is_headline "${m}" "${p}" "${b}" "$(flname "${f}")" spread && continue
      trim_has 8 && [ "${p}" = 65536 ] && [ "${t}" -gt 1 ] && continue
      ing "m-$(shape_label "${m}" "${p}" "${b}" "${f}" spread)-t${t}" m2 "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" "${m}" "${p}" "${b}" "${f}" spread
    done; done; done; done
    for b in 1 64; do
      [ "${b}" = 64 ] && trim_has 2 && continue
      ing "m-$(shape_label mem 256 "${b}" "${INFLIGHT}" plain)-t${t}" m2 "${BUILD_SHA}" "${BASE_B}" "" "${LG_NEW}" mem 256 "${b}" "${INFLIGHT}" plain
    done
  done
  # sw: listeners, then receive windows (mem 4 KiB b64 fire-and-forget).
  if [ "${SKIP_SW}" != 1 ]; then
  for t in $(seq 1 "${SW_TRIALS}"); do
    trim_has 6 && [ "${t}" -gt 1 ] && continue
    order="1 2 4 8"; [ $((t % 2)) = 0 ] && order="8 4 2 1"
    for n in ${order}; do
      trim_has 3 && { [ "${n}" = 1 ] || [ "${n}" = 8 ]; } && continue
      local cenv=""; [ "${n}" -gt 4 ] && cenv="FELIX_PUB_CONN_POOL=${n}"
      benv="FELIX_QUIC_LISTENERS=${n} FELIX_DURABLE_FSYNC_MODE=on_commit ${DUR_PROFILE}"
      ing "sw-l${n}-mem-p4096-b64-ff-t${t}" sw "${BUILD_SHA}" "${benv}" "${cenv}" "${LG_NEW}" mem 4096 64 ff spread "${n}"
    done
    order="default 32 64"; [ $((t % 2)) = 0 ] && order="64 32 default"
    for w in ${order}; do
      trim_has 4 && [ "${w}" = 64 ] && continue
      benv="${BASE_B}"
      [ "${w}" != default ] && benv="${benv} FELIX_BROKER_PUB_CONN_RECV_WINDOW=$((w * 1048576)) FELIX_BROKER_PUB_STREAM_RECV_WINDOW=$((w * 1048576))"
      ing "sw-w${w}-mem-p4096-b64-ff-t${t}" sw "${BUILD_SHA}" "${benv}" "" "${LG_NEW}" mem 4096 64 ff spread
    done
  done
  fi
}
fl_of() { [ "$1" = ff ] && echo ff || echo "${INFLIGHT}"; }

# ------------------------------------------------------------- bookkeeping
is_done() { [ -e "${OUT}/cells/${1}/done" ] || [ -e "${OUT}/final/${1}.done" ]; }
spec_name() { printf '%s' "${1%%|*}"; }
count_done() { local n=0 d; for d in "${OUT}/cells/"$1/; do [ -e "${d}done" ] && n=$((n + 1)); done; echo "${n}"; }
nwords() { set -- $1; echo "$#"; }

# Cells each block runs, for the estimate: tune = streams x 2 modes; ab = pairs x payloads x trials x 2
# systems; lat = trials x payloads x (2 per Felix pair + 1 for core).
block_cells() {
  local n
  case "$1" in
    nats-tune) echo $(( $(nwords "${STREAM_TUNE}") * 2 )) ;;
    nats-ab) echo $(( $(nwords "${AB_PAIRS}") * $(nwords "${AB_PAYLOADS}") * AB_TRIALS * 2 )) ;;
    nats-lat)
      n=$(( $(nwords "${LAT_PAIRS}") * 2 ))
      case " ${LAT_PAIRS} " in *" core "*) n=$((n - 1)) ;; esac
      echo $(( n * $(nwords "${LAT_PAYLOADS}") * NATS_LAT_TRIALS )) ;;
    *) echo 0 ;;
  esac
}
block_total_x10() {
  case "$1" in
    nats-install) echo $((NATS_INSTALL_MIN * 10)) ;;
    nats-tune) echo $(( $(block_cells "$1") * MIN_ING_X10 )) ;;
    nats-ab) echo $(( $(block_cells "$1") * MIN_ING_X10
      + $(printf '%s\n' ${AB_PAIRS} | grep -cE '^(dur|per)-') * $(nwords "${AB_PAYLOADS}") * AB_TRIALS * FRESH_X10 )) ;;
    nats-lat) echo $(( $(block_cells "$1") * MIN_LAT_X10 )) ;;
  esac
}
block_pending_x10() {   # the block's estimate less the cells already done
  local tot done_n=0 per="${MIN_ING_X10}" r
  tot="$(block_total_x10 "$1")"
  [ "${IGNORE_DONE:-0}" = 1 ] && { echo "${tot}"; return; }
  is_done "$1" && { echo 0; return; }
  case "$1" in
    nats-tune) done_n="$(count_done 'nats-stream-tune-*')" ;;
    nats-ab) done_n="$(count_done 'ab-*')" ;;
    nats-lat) done_n=$(( $(count_done 'felix-lat-*') + $(count_done 'nats-lat-*') )); per="${MIN_LAT_X10}" ;;
  esac
  r=$(( tot - done_n * per ))
  [ "${r}" -lt 0 ] && r=0
  echo "${r}"
}
spec_x10() {
  local name kind
  IFS='|' read -r name _ kind _ <<<"$1"
  if [ "${kind}" = block ]; then block_pending_x10 "${name}"
  elif is_done "${name}" && [ "${IGNORE_DONE:-0}" != 1 ]; then echo 0
  elif [ "${kind}" = lat ]; then echo "${MIN_LAT_X10}"
  else echo "${MIN_ING_X10}"; fi
}
compute_rem() {   # COST[i] = tenths of minutes for entry i; REM[i] = pending tenths of entries i..end
  local i acc=0 c name kind ref benv lg stream key prevkey="" prevlg="" arm prevarm="${NEW_ARM}"
  M=${#PSPEC[@]}
  REM=(); COST=()
  for ((i = 0; i < M; i++)); do
    c="$(spec_x10 "${PSPEC[i]}")"
    IFS='|' read -r name _ kind ref benv _ lg stream _ <<<"${PSPEC[i]}"
    if [ -n "${RELEASE_SHA}" ] && [ "${c}" -gt 0 ]; then
      arm="$(arm_of "${name}")"
      [ "${arm}" = "${prevarm}" ] || { c=$((c + SWITCH_X10)); prevkey=""; prevlg=""; }
      prevarm="${arm}"
    fi
    if [ "${kind}" = block ]; then
      prevkey=""   # a block leaves NATS on the broker; the next Felix cell restarts it
    else
      key="${ref}|${benv}"
      if [ "${c}" -gt 0 ]; then
        [ "${key}" != "${prevkey}" ] && c=$((c + RESTART_X10))
        [ "${lg}" != "${prevlg}" ] && [ -n "${prevlg}" ] && c=$((c + LGSWAP_X10))
        [ "${stream}" != perf-durable ] || c=$((c + FRESH_X10))
      fi
      prevkey="${key}"; prevlg="${lg}"
    fi
    COST[i]="${c}"
  done
  for ((i = M; i >= 0; i--)); do
    [ "${i}" -lt "${M}" ] && acc=$((acc + COST[i]))
    REM[i]=${acc}
  done
}
hours_of() { awk -v x="$1" 'BEGIN { printf "%.1f", x / 600 }'; }
# Setup, gate reruns and the token refreshes (one per 6 h) on top of the cells.
total_x10() { echo $(( REM[0] + ${PREWRITE_X10:-0} + SETUP_MIN * 10 + GATE_RETRY_ALLOW * MIN_ING_X10 + 50 )); }

# Pick the lowest trim level whose full plan fits MAX_HOURS.
choose_trim() {
  local saved="${OUT}/final/trim" lvl
  if [ "${PAGE_ONLY}${PAUSE_ONLY}" != 00 ]; then
    [ "${TRIM_ARG:-0}" = 0 ] || { echo "!! PAGE_ONLY and PAUSE_ONLY have no spare cells; use --trim=0" >&2; exit 2; }
    TRIM_ARG=0
  fi
  # Kept for a resume without --trim, but not from a smoke run.
  if [ -n "${TRIM_ARG:-${TRIM_FORCE}}" ]; then
    TRIM="${TRIM_ARG:-${TRIM_FORCE}}"; build_plan; compute_rem
    [ "${dry}" = 1 ] || [ "${SMOKE_ONLY}" = 1 ] || echo "${TRIM}" > "${saved}"
    return
  fi
  if [ -s "${saved}" ] && [ "${dry}" = 0 ]; then TRIM="$(cat "${saved}")"; build_plan; compute_rem; return; fi
  for lvl in 0 1 2 3 4 5 6 7 8 9 10 11; do
    TRIM="${lvl}"; build_plan
    IGNORE_DONE=1 compute_rem
    [ "$(total_x10)" -le $((MAX_HOURS * 600)) ] && break
  done
  OVER=0
  [ "$(total_x10)" -le $((MAX_HOURS * 600)) ] || OVER=1
  [ "${dry}" = 0 ] && [ "${SMOKE_ONLY}" = 0 ] && { mkdir -p "${OUT}/final"; echo "${TRIM}" > "${saved}"; }
  IGNORE_DONE=0 compute_rem
}
trim_text() {
  case "$1" in
    0) echo "nothing" ;;
    1) echo "64 KiB b1 cells" ;;
    2) echo "64 KiB b1 cells, plain-key b64" ;;
    3) echo "64 KiB b1 cells, plain-key b64, listeners 1 and 8" ;;
    4) echo "64 KiB b1 cells, plain-key b64, listeners 1 and 8, window 64 MiB" ;;
    5) echo "64 KiB b1 cells, plain-key b64, listeners 1 and 8, window 64 MiB, latency curve at 4 in flight" ;;
    6) echo "64 KiB b1 cells, plain-key b64, listeners 1 and 8, window 64 MiB, latency curve at 4 in flight, second trial of the sweeps" ;;
    8) echo "$(trim_text 7), second trial of the 64 KiB cells" ;;
    11) echo "$(trim_text 10), second trial of the 256 B latency-curve cells" ;;
    10) echo "$(trim_text 9), second trial of the defaults latency and overload cells" ;;
    9) echo "$(trim_text 8), NATS pairing per-b64 (periodic fsync)" ;;
    7) echo "64 KiB b1 cells, plain-key b64, listeners 1 and 8, window 64 MiB, latency curve at 4 in flight, second trial of the sweeps, third one-in-flight latency trial" ;;
  esac
}

# kv_nums: summarize.py --kv on stdin -> "append ingress drops cores publish", empty without a
# steady window. append is "-" for a build declared to have no append counter, and "!" when a
# build that should count read zero.
kv_nums() {
  awk -F= '{ v[$1] = $2 } END { if (v["ss_append_mb_s"] != "") a = sprintf("%.1f", v["ss_append_mb_s"]); else if (v["append_counter"] == "missing") a = "-"; else if (v["append_counter"] == "zero") a = "!"; if (a != "") printf "%s %.1f %.0f %.2f %.1f\n", a, v["ss_ingress_mb_s"], v["ss_drops_s"], v["ss_cores"], v["ss_publish_mb_s"] }'
}
self_test() {
  local got
  got="$(printf 'ss_append_mb_s=12.34\nss_ingress_mb_s=99.96\nss_drops_s=3.2\nss_cores=7.5\nss_publish_mb_s=80.04\n' | kv_nums)"
  [ "${got}" = "12.3 100.0 3 7.50 80.0" ] || { echo "!! self-test: kv_nums gave '${got}'" >&2; return 1; }
  got="$(printf 'ss_append_mb_s=\nss_ingress_mb_s=99.96\nss_drops_s=3.2\nss_cores=7.5\nss_publish_mb_s=80.04\nappend_counter=missing\n' | kv_nums)"
  [ "${got}" = "- 100.0 3 7.50 80.0" ] || { echo "!! self-test: kv_nums without an append counter gave '${got}'" >&2; return 1; }
  [ -z "$(printf '' | kv_nums)" ] || { echo "!! self-test: kv_nums on empty input" >&2; return 1; }
  grep -q -- '"--kv"' "${here}/summarize.py" || { echo "!! self-test: summarize.py has no --kv" >&2; return 1; }
  echo "self-test: kv parsing ok"
}

# ----------------------------------------------------------------- dry run
if [ "${dry}" = 1 ]; then
  self_test || exit 4
  choose_trim
  echo "session ${SESSION}  results ${OUT}"
  echo "BUILD_SHA ${BUILD_SHA}"
  if [ "${SKIP_GATE}" = 1 ]; then echo "stage 0 skipped (SKIP_GATE=1)"
  else echo "P9_SHA    ${P9_SHA}"; echo "OLD_LOADGEN ${OLD_LOADGEN}"; fi
  [ -z "${RELEASE_SHA}" ] || echo "baseline arm ${BASE_ARM}: ${BASELINE_REF:-release} ${RELEASE_SHA:0:12} (pair step, on the same VMs as BUILD_SHA, ${NEW_ARM})"
  echo "broker env: ${BASE_B} (+ lib.sh base: ACK_ON_COMMIT=1 STORAGE_IO_URING=1 IO_RUNTIME_THREADS=0 UDP buffers 24 MiB, MTU_UPPER_BOUND=3872)"
  echo "client env: ${CLIENT_B}"
  if [ -n "${RELEASE_SHA}" ]; then
    echo "ingest clients: ${BASE_ARM} $(arm_client_mode "${BASE_ARM}"), ${NEW_ARM} $(arm_client_mode "${NEW_ARM}") (plain: a pooled client per publisher; cluster: one client per generator)"
  else echo "ingest clients: ${CELL_CLIENT_MODE:-cluster where the loadgen has it}"; fi
  echo "listeners reported but not judged for: ${LISTENER_REPORT_ONLY:-none}"
  echo "cell run: ${CELL_SECS} s, ${PER} publishers/generator x ${NGEN} generators, ${KEYS} keys, shared --start-at, in flight ${INFLIGHT} when acked"
  echo "trim level ${TRIM}: trimmed: $(trim_text "${TRIM}")"
  echo
  for ((i = 0; i < M; i++)); do
    IFS='|' read -r name step kind ref benv cenv lg stream p b f sh gens chk <<<"${PSPEC[i]}"
    st=""; is_done "${name}" && st=" [done]"
    if [ "${kind}" = block ]; then
      printf '[%3d/%d] %-44s %-4s block: %s cells, est %s min%s\n' "$((i + 1))" "${M}" "${name}" "${step}" "$(block_cells "${name}")" "$(( $(block_total_x10 "${name}") / 10 ))" "${st}"
      continue
    fi
    printf '[%3d/%d] %-44s %-4s %-6s %s lg=%s %-12s p=%-5s b=%-2s %-4s keys=%-5s est=%sm%s\n' "$((i + 1))" "${M}" "${name}" "${step}" "${kind}" "${ref:0:8}" "${lg}" "${stream}" "${p}" "${b}" "${f}" "${sh}" "$(awk -v x="${COST[i]}" 'BEGIN { printf "%.1f", x / 10 }')" "${st}"
  done
  echo
  if [ "${PAUSE_ONLY}" = 0 ]; then
  echo "NATS block detail (run by nats/*.sh, resumable):"
  [ "${SKIP_NATS_TUNE}" = 1 ] || echo "  nats-tune: STREAM_TUNE='${STREAM_TUNE}' x default,memory modes (nats/stream-tune.sh); best stream count becomes AB_STREAMS"
  echo "  nats-ab: AB_PAIRS='${AB_PAIRS}' AB_PAYLOADS='${AB_PAYLOADS}' AB_TRIALS=${AB_TRIALS} (interleave.sh), Felix side at ${BUILD_SHA:0:8}, ${BASE_B}"
  [ "${SKIP_NATS_LAT}" = 1 ] || echo "  nats-lat: LAT_PAIRS='${LAT_PAIRS}' LAT_PAYLOADS='${LAT_PAYLOADS}' TRIALS=${NATS_LAT_TRIALS} (nats-latency.sh)"
  echo "  curve: in flight 64 reuses the matrix cells m-{mem,dur}-p{256,4096}-b1-ack-spread"
  echo
  fi
  for s in smoke pause pair s0 s0b df m1 lat net m2 sw; do
    n=0; x=0
    for ((i = 0; i < M; i++)); do
      [ "${PSTEP[i]}" = "${s}" ] || continue
      n=$((n + 1)); x=$((x + COST[i]))
    done
    [ "${n}" = 0 ] || printf 'step %-4s %3d plan lines  ~%s h\n' "${s}" "${n}" "$(hours_of "${x}")"
  done
  cells=0
  for ((i = 0; i < M; i++)); do
    IFS='|' read -r name _ kind _ <<<"${PSPEC[i]}"
    if [ "${kind}" = block ]; then cells=$((cells + $(block_cells "${name}"))); else cells=$((cells + 1)); fi
  done
  tot="$(total_x10)"
  [ "${PAUSE_ONLY}" = 0 ] || printf 'before the first cell: %s GB of plain writes with Felix stopped, about %s min\nload on durable streams: %d min in %d cells\n' \
    "${PREWRITE_GB}" "$(awk -v x="${PREWRITE_X10}" 'BEGIN { printf "%.1f", x / 10 }')" "$(( cells * CELL_SECS / 60 ))" "${cells}"
  printf 'the cells alone: %s h, $%s\n' "$(hours_of "${REM[0]}")" "$(awk -v x="${REM[0]}" -v p="${PRICE_PER_HOUR}" 'BEGIN { printf "%.2f", x / 600 * p }')"
  printf 'setup %d min (start, repair, preflight, missing builds); %d gate reruns and token refreshes %d min; restarts for ref/env changes %d min each, loadgen swaps %d min\n' \
    "${SETUP_MIN}" "${GATE_RETRY_ALLOW}" "$(( (GATE_RETRY_ALLOW * MIN_ING_X10 + 50) / 10 ))" "$((RESTART_X10 / 10))" "$((LGSWAP_X10 / 10))"
  [ "${OVER}" = 1 ] && echo "!! WARNING: even the deepest trim exceeds ${MAX_HOURS} h; a live run refuses without --force"
  printf 'cells %d (%d plan lines), total about %s h, estimated cost $%s at $%s/h (budget %s h)\n' "${cells}" "${M}" "$(hours_of "${tot}")" \
    "$(awk -v x="${tot}" -v p="${PRICE_PER_HOUR}" 'BEGIN { printf "%.0f", x / 600 * p }')" "${PRICE_PER_HOUR}" "${MAX_HOURS}"
  builds=1; [ -z "${RELEASE_SHA}" ] || builds=2; [ "${SKIP_GATE}" = 1 ] || builds=$((builds + 2))
  whole_cost "${tot}" "${PRICE_PER_HOUR}" "$(idle_price 1 "${NGEN}" 0)" "${builds}"
  exit 0
fi

# ---------------------------------------------------------------- live run
[[ "${BUILD_SHA}" =~ ^[0-9a-f]{40}$ ]] || { echo "!! BUILD_SHA must be a 40-char commit sha" >&2; exit 2; }
[ -f "${here}/sessions/${SESSION}.env" ] || { echo "!! no sessions/${SESSION}.env" >&2; exit 2; }
claim_campaign || exit 1
on_exit() {
  local rc=$?
  trap '' INT TERM HUP   # a second signal must not cut the deallocation short
  release_vms "${rc}"; rc=$?
  # A budget stop still leaves a report.
  [ "${PAUSE_ONLY}" = 0 ] || [ "${VMS_STARTED}" = 0 ] || python3 "${here}/summarize.py" "${OUT}" || true
  release_campaign
  exit "${rc}"
}
trap on_exit EXIT
trap 'plog "interrupted"; exit 143' INT TERM HUP
exec >> "${RUNOUT}" 2>&1

cd "${here}" || exit 1
session="${SESSION}"
set -a; source session.env; SESSION="${session}"; source "sessions/${SESSION}.env"; set +a
SESSION="${session}"
export SESSION OUT BUILD_SHA
mkdir -p "${OUT}/system" "${OUT}/final" "${here}/sessions/${SESSION}-results/system"
refuse=""
if [ -n "${RELEASE_SHA}" ] && [ "${SKIP_GATE}" != 1 ]; then
  refuse="the gate's old broker cannot run under the baseline's checks; set SKIP_GATE=1 with BASELINE_REF"
elif { [ -n "${RELEASE_SHA}" ] || [ "${PAUSE_ONLY}" = 1 ]; } && [ "${SHARDS:-12}" != 48 ]; then
  refuse="the streams of ${SESSION} get SHARDS=${SHARDS:-12}, and the cells expect 48; put SHARDS=\"48\" in its inventory"
else
  why="$(record_arms 2>&1)" || refuse="${why#!! }"
fi

eta() {   # eta <tenths of minutes from now> -> HH:MM UTC
  local at=$(( $(date +%s) + $1 * 6 ))
  date -u -r "${at}" +%H:%M 2>/dev/null || date -u -d "@${at}" +%H:%M
}
plog() { printf '%s UTC  %s\n' "$(date -u +%H:%M)" "$*" >> "${PLOG}"; printf '%s PROGRESS %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die() { plog "FAIL $*"; plog DONE; exit 1; }

# shellcheck source=lib.sh
source "${here}/lib.sh"
BROKER_VM="$(broker_vm 0)"
read -r -a GENS <<<"${LOADGENS}"
VMS_STARTED=1   # session.sh leaves them up, so every way out from here deallocates them
[ -z "${refuse}" ] || die "${refuse}"

choose_trim
if [ "${OVER}" = 1 ] && [ "${FORCE}" != 1 ]; then
  echo "!! the deepest trim still exceeds ${MAX_HOURS} h ($(hours_of "$(total_x10)") h); refusing without --force" >&2
  plog "FAIL plan exceeds ${MAX_HOURS} h ($(hours_of "$(total_x10)") h); not started"; exit 3
fi
plog "[0/${M}]  START final campaign on ${BUILD_SHA:0:8}$([ "${SKIP_GATE}" = 1 ] || echo " vs ${P9_SHA:0:8}") (${SESSION}), trim ${TRIM} ($(trim_text "${TRIM}"))  ETA $(eta "$(total_x10)")"

# ------------------------------------------------------------------- setup
do_mtu() {
  local mtu vm
  mtu='dev=$(ip route show default | awk "{print \$5; exit}"); ip link set dev $dev mtu 3900; for vf in /sys/class/net/$dev/lower_*; do [ -e "$vf" ] && ip link set dev "$(basename $vf | sed s/^lower_//)" mtu 3900; done; systemctl disable --now unattended-upgrades >/dev/null 2>&1; systemctl mask unattended-upgrades >/dev/null 2>&1; echo "$(hostname) mtu=$(cat /sys/class/net/$dev/mtu) uu=$(systemctl is-enabled unattended-upgrades 2>&1)"'
  for vm in $(az vm list -g "${GROUP}" --query '[].name' -o tsv); do
    (run_on_str "${vm}" "${mtu}" 2>&1 | grep 'mtu=') &
  done
  wait
}

# do_preflight: one line per check, PREFLIGHT OK or PREFLIGHT FAIL.
do_preflight() {
  local bip="${BROKER_IPS%%,*}" fail=0 vm out r mbs f
  nic='dev=$(ip route show default | awk "{print \$5; exit}"); echo "mtu=$(cat /sys/class/net/$dev/mtu) uu=$(systemctl is-enabled unattended-upgrades 2>&1)"'
  for vm in $(az vm list -g "${GROUP}" --query '[].name' -o tsv); do
    out="$(run_on_str "${vm}" "${nic}; case ${vm} in *loadgen*) ping -M do -s 3872 -c 3 -W 2 ${bip} >/dev/null 2>&1 && echo path=ok || echo path=bad;; esac" 2>&1 | grep 'mtu=\|path=' | tr '\n' ' ')"
    r=BAD
    case "${out}" in *mtu=3900*uu=masked*) r=OK ;; esac
    case "${vm}" in *loadgen*) case "${out}" in *path=ok*) ;; *) r=BAD ;; esac ;; esac
    printf '%-28s %s %s\n' "${vm}" "${r}" "${out}"; [ "${r}" = OK ] || fail=1
  done
  out="$(run_on_str "${BROKER_VM}" 'findmnt -n -o SOURCE /data; systemctl is-active felix-broker; grep -c NODE_REFRESH_TOKEN_FILE /etc/felix/broker.env; test -s /etc/felix/node.refresh_token && echo refresh=yes' 2>&1 | grep -v '^\[std\|Enable succ\|__RUNOK' | tr '\n' ' ')"
  case "${out}" in
    */dev/md0*active*1*refresh=yes*) printf '%-28s OK %s\n' broker-storage-auth "${out}" ;;
    *) printf '%-28s BAD %s\n' broker-storage-auth "${out}"; fail=1 ;;
  esac
  f="${OUT}/system/${BROKER_VM}.fio.txt"
  mbs="$(grep -h 'seq256k-j1.mb_s=' "${f}" 2>/dev/null | cut -d= -f2 | cut -d. -f1)"
  if [ -n "${mbs}" ] && [ "${mbs}" -ge "${FIO_MIN}" ]; then printf '%-28s OK %s MB/s\n' fio "${mbs}"; else printf '%-28s BAD %s\n' fio "${mbs:-none}"; fail=1; fi
  [ "${fail}" = 0 ] && echo "PREFLIGHT OK" || echo "PREFLIGHT FAIL"
}

setup_session() {
  local down f
  set_deadline "${MAX_HOURS}" "${PRICE_PER_HOUR}" "$(idle_price 1 "${NGEN}" 0)" || die "no stop time for the VMs"
  down="$(az vm list -g "${GROUP}" -d --query "[?powerState!='VM running'].name" -o tsv 2>/dev/null)"
  if [ -z "${down}" ] && [ -e "${OUT}/final/setup.ok" ]; then
    plog "setup: session already running and prepared; skipping"
    return 0
  fi
  rm -f "${OUT}/final/setup.ok"
  rm -rf "${OUT}/prewrite"   # a started VM may have other local drives
  plog "setup: starting ${GROUP}"
  # shellcheck disable=SC2046
  az vm start --ids $(az vm list -g "${GROUP}" --query '[].id' -o tsv) -o none || die "start ${GROUP}"
  run_on_str "${BROKER_VM}" 'systemctl stop felix-broker; /usr/local/sbin/felix-mount-data.sh >/tmp/mount.log 2>&1; echo __RUNOK__' >/dev/null 2>&1
  do_mtu > "${OUT}/final/mtu.txt" 2>&1
  if [ -n "${RELEASE_SHA}" ]; then
    unpair_stale || die "could not set aside half-measured pairs"
    compute_rem
    ensure_builds
    switch_arm "${NEW_ARM}"
  else
    SESSION="${SESSION}" "${here}/reseed.sh" > "${OUT}/final/reseed.txt" 2>&1 || die "reseed (see ${OUT}/final/reseed.txt)"
    distribute_token || die "client token"
    finalize_incarnations || die "finalize incarnations"
  fi
  f="${OUT}/system/${BROKER_VM}.fio.txt"
  [ -f "${f}" ] && mv "${f}" "${f%.txt}.pre-final-$(date +%H%M).txt"
  SESSION="${SESSION}" "${here}/fio-baseline.sh" > "${OUT}/final/fio.txt" 2>&1
  do_preflight > "${OUT}/final/preflight.txt" 2>&1
  if ! grep -q 'PREFLIGHT OK' "${OUT}/final/preflight.txt"; then
    plog "FAIL preflight (see ${OUT}/final/preflight.txt)"; plog DONE; exit 1
  fi
  plog "setup: preflight OK"
  touch "${OUT}/final/setup.ok"
}

have_label() {   # installed on the broker, not just listed in the inventory
  agent_on "${BROKER_VM}" "test -e /opt/felix/$1/REF" >/dev/null 2>&1
}
ensure_builds() {
  local lbl tag sha got
  local lbls=("${BUILD_SHA}") tags=("${LG_NEW}")
  if [ "${SKIP_GATE}" != 1 ]; then lbls+=("${P9_SHA}" "${BUILD_SHA}-fp"); tags=(old "${LG_NEW}"); fi
  [ -z "${RELEASE_SHA}" ] || { lbls+=("${RELEASE_SHA}"); tags+=("${BASE_ARM}"); }
  for lbl in "${lbls[@]}"; do
    have_label "${lbl}" && continue
    plog "build: ${lbl:0:8}$([ "${lbl}" != "${lbl%-fp}" ] && echo -fp) not installed; deploy-ref.sh (15-25 min)"
    SESSION="${SESSION}" "${here}/deploy-ref.sh" "${lbl%-fp}" $([ "${lbl}" != "${lbl%-fp}" ] && echo --fp) > "${OUT}/final/build-${lbl:0:12}.txt" 2>&1 \
      || die "build ${lbl} (see ${OUT}/final/build-${lbl:0:12}.txt)"
  done
  # Side-by-side loadgens: old and new stay on every generator, a cell swaps one in with cp.
  for tag in "${tags[@]}"; do
    sha="$(lg_sha "${tag}")"
    got="$(agent_on "${GENS[$((${#GENS[@]} - 1))]}" "cat /etc/felix/loadgen.${tag}.ref 2>/dev/null || true" 2>/dev/null | grep -E '^[0-9a-f]{40}$' | head -1)"
    [ "${got}" = "${sha}" ] && continue
    # Provisioning leaves one loadgen installed.
    if ! par_on "${OUT}/system" lgcheck "grep -q ${sha} /etc/felix/loadgen.ref" "${GENS[@]}"; then
      plog "build: loadgen ${tag} ${sha:0:8}"
      SESSION="${SESSION}" "${here}/deploy-loadgen.sh" "${sha}" > "${OUT}/final/build-loadgen-${tag}.txt" 2>&1 \
        || die "loadgen ${tag} build (see ${OUT}/final/build-loadgen-${tag}.txt)"
    fi
    par_on "${OUT}/system" "lgstash-${tag}" "cp /usr/local/bin/felix-loadgen /usr/local/bin/felix-loadgen.${tag}
echo ${sha} > /etc/felix/loadgen.${tag}.ref" "${GENS[@]}" || die "stash loadgen ${tag}"
  done
}

lg_sha() { case "$1" in old) echo "${OLD_LOADGEN}" ;; "${LG_NEW}") echo "${BUILD_SHA}" ;; *) echo "${RELEASE_SHA}" ;; esac; }
CURRENT_LG=""
use_lg() {   # old, new or an arm: swap the generators' felix-loadgen
  [ "${CURRENT_LG}" = "$1" ] && return 0
  local sha; sha="$(lg_sha "$1")"
  par_on "${OUT}/system" lgarm "test \"\$(cat /etc/felix/loadgen.$1.ref)\" = ${sha}
cp /usr/local/bin/felix-loadgen.$1 /usr/local/bin/felix-loadgen
echo \"lg.sha256=\$(sha256sum /usr/local/bin/felix-loadgen | cut -d' ' -f1)\"" "${GENS[@]}" || return 1
  record_loadgen "$1"
  echo "${sha}@${sha}" > "${here}/sessions/${SESSION}.loadgen-ref"
  CURRENT_LG="$1"
}

collect_facts() {
  local cmds
  {
    echo "session=${SESSION} region=${LOCATION} group=${GROUP}"
    [ -z "${RELEASE_SHA}" ] || echo "${BASE_ARM}: baseline ${BASELINE_REF:-release} ${RELEASE_SHA}; ${NEW_ARM}: ${BUILD_SHA}"
    echo "BUILD_SHA=${BUILD_SHA} P9_SHA=${P9_SHA} OLD_LOADGEN=${OLD_LOADGEN}"
    echo "trim=${TRIM} ($(trim_text "${TRIM}"))"
    echo "driver BASE_B=${BASE_B}"
    echo "driver DEFAULTS_B=${DEFAULTS_B}"
    echo "driver CLIENT_B=${CLIENT_B}"
    echo "CELL_SECS=${CELL_SECS} PER=${PER} NGEN=${NGEN} KEYS=${KEYS} INFLIGHT=${INFLIGHT}"
    echo "lib.sh base_overrides:"; base_overrides | sed 's/^/  /'
    echo "broker build features: none (release.yml and docker/broker.Dockerfile build without --features, so the telemetry feature and felix_broker_ingress_* metrics are absent; shed is measured as loadgen sent minus broker accepted bytes)"
    echo "Exact conditions (main campaign, every Felix cell), against the product default:"
    echo "  FELIX_ACK_ON_COMMIT=1          default off  (DIFFERS)"
    echo "  FELIX_PUB_INGRESS_WAIT=1       default off  (DIFFERS)"
    echo "  FELIX_STORAGE_IO_URING=1       default off  (DIFFERS, from lib.sh)"
    echo "  FELIX_QUIC_LISTENERS=4         default derived: 4 on 8 cores"
    echo "  FELIX_DURABLE_FSYNC_MODE       on_commit; periodic in the periodic latency cells"
    echo "  FELIX_IO_RUNTIME_THREADS=0, FELIX_UDP_RECV/SEND_BUFFER=25165824, FELIX_MTU_UPPER_BOUND=3872 (harness)"
    echo "  client: FELIX_UDP_RECV/SEND_BUFFER=25165824, FELIX_MTU_UPPER_BOUND=3872; no pool, ack-threshold or shard-stream override"
    echo "defaults-* cells: ${DEFAULTS_B} (ACK_ON_COMMIT=0 and IO_URING=0 equal the product default; INGRESS_WAIT unset)"
    echo "ingest clients: $([ -z "${RELEASE_SHA}" ] || echo "${BASE_ARM} $(arm_client_mode "${BASE_ARM}"), ")${NEW_ARM} cluster; listeners reported but not judged for: ${LISTENER_REPORT_ONLY:-none}"
    echo "sweep and NATS settings: STREAM_TUNE=${STREAM_TUNE} AB_PAIRS=${AB_PAIRS} AB_PAYLOADS=${AB_PAYLOADS} AB_TRIALS=${AB_TRIALS} LAT_PAIRS=${LAT_PAIRS} LAT_PAYLOADS=${LAT_PAYLOADS} NATS_LAT_TRIALS=${NATS_LAT_TRIALS}"
  } > "${OUT}/final/config.txt"
  az vm list -g "${GROUP}" -d --query "[].{name:name,size:hardwareProfile.vmSize,location:location,zones:zones,power:powerState,ip:privateIps}" -o table > "${OUT}/final/vm-sizes.txt" 2>&1 || true
  cmds='echo "== kernel"; uname -a; cat /proc/cmdline; head -3 /etc/os-release
echo "== cpu"; lscpu
echo "== memory"; free -m; cat /sys/kernel/mm/transparent_hugepage/enabled 2>/dev/null
echo "== nic"; dev=$(ip route show default | awk "{print \$5; exit}"); ip -d link show "$dev"; ethtool -i "$dev" 2>/dev/null; ethtool -l "$dev" 2>/dev/null; ethtool -g "$dev" 2>/dev/null
echo "== sysctl"; sysctl -a 2>/dev/null | grep -E "^(net\.core|net\.ipv4\.udp|net\.ipv4\.tcp_[rw]mem|vm\.(swappiness|dirty_[a-z_]+|max_map_count)|kernel\.(io_uring_disabled|sched_[a-z_]+))"
echo "== limits"; ulimit -n
echo "== tools"; fio --version 2>/dev/null; perf --version 2>/dev/null
echo "== felix env (secrets removed)"; for f in /etc/felix/*.env; do [ -e "$f" ] && { echo "-- $f"; grep -vE "TOKEN|SECRET|PASSWORD|BOOTSTRAP" "$f"; }; done
echo "== units"; systemctl cat felix-broker 2>/dev/null | grep -vE "TOKEN|SECRET|PASSWORD|BOOTSTRAP"
echo "== data"; df -h /data 2>/dev/null; findmnt -no SOURCE,FSTYPE,OPTIONS /data 2>/dev/null; cat /proc/mdstat 2>/dev/null'
  par_on "${OUT}/system" facts "${cmds}" "${BROKER_VM}" "${GENS[@]}" || true
}

# --------------------------------------------------------- cell machinery
source "${here}/cells.sh"
# shellcheck source=rf3-streams.sh
source "${here}/rf3-streams.sh"
export NATS_MTU=3900
# Durable cells start on a recreated stream, in the NATS scripts too; see fresh_durable.
export FELIX_RESET=recreate STREAM_RF=1 STREAM_CONSISTENCY=Leader DURABLE_PREP=fresh_durable
export SESSION CELL_SECS RESUME=1 WIPE_DURABLE=0 PROFILE=0 PROFILE_CELLS='^s0-profile' PROFILE_SECS=40
export EXTRA_LOADGEN_ENV="${CLIENT_B}"
export EXTRA_BROKER_ENV="FELIX_MTU_UPPER_BOUND=3872"   # applied last by merge_env
NATS_ACTIVE=1   # unknown at start: stop NATS before the first Felix cell
arm_streams() { reset_streams perf perf-durable; }
ensure_ready() { single_ready && repl_status > "${ARM_DIR}/last-replication.txt"; }
use_arm_loadgen() { CURRENT_LG=""; use_lg "$1"; }
LOGGED="${OUT}/final/logged.txt"; touch "${LOGGED}"
mark_logged() { echo "$1" >> "${LOGGED}"; }

ackpcts() {
  grep -h '^LOADGEN_JSON' "$1"/*.run.txt 2>/dev/null | python3 -I -c '
import json, sys, statistics as st
a, d = [], []
for l in sys.stdin:
    try:
        j = json.loads(l.split(" ", 1)[1])
    except Exception:
        continue
    x = j.get("ack_latency_us") or j.get("batch_ack_latency_us")
    if x:
        a.append(x)
    y = j.get("delivery_latency_us")
    if y:
        d.append(y)
def f(rs):
    return "/".join(str(int(st.median([r.get(k, 0) for r in rs]))) for k in ("p50", "p99", "p999")) if rs else "-"
print("ack p50/p99/p999 us %s" % f(a) + (", delivery %s" % f(d) if d else ""))'
}
# cell_nums <dir>: append ingress drops cores publish
cell_nums() { python3 -I "${here}/summarize.py" --kv "$1" 2>/dev/null | kv_nums; }
# ack_proof <dir>: what the broker process ran with and what the commit path did during the cell.
# FELIX_ACK_ON_COMMIT comes from /proc/<pid>/environ at the cell's start; syncs is the delta of
# felix_storage_sync_total, so a durable cell with acks after commit shows flushes. It cannot show
# that a given ack waited; the defaults-* cells' ack latency is the contrast.
# shed_line <dir>: what the loadgen sent against what the broker took in. The release broker has
# no telemetry feature, so felix_broker_ingress_dropped_total does not exist; shed is
# sent - accepted, from the loadgen's published records x payload against the broker's
# felix_publish_bytes_total delta over the cell. Approximate (framing may count), so read a ratio
# near 100% as "nothing shed". The telemetry counter is added when the broker exports it.
shed_line() {
  local dir="$1" b a pb pa sent out
  b="${dir}/${BROKER_VM}.before.txt"; a="${dir}/${BROKER_VM}.after.txt"
  pb="$(sed -n 's/^m\.publish_bytes=//p' "${b}" 2>/dev/null | tail -1)"; pa="$(sed -n 's/^m\.publish_bytes=//p' "${a}" 2>/dev/null | tail -1)"
  sent="$(grep -h '^LOADGEN_JSON' "${dir}"/*.run.txt 2>/dev/null | python3 -I -c '
import json, sys
t = 0
for l in sys.stdin:
    try:
        j = json.loads(l.split(" ", 1)[1])
    except Exception:
        continue
    t += int(j.get("published", 0)) * int(j.get("payload_bytes", 0))
print(t)')"
  if [ -n "${pb}" ] && [ -n "${pa}" ] && [ -n "${sent}" ] && [ "${sent}" -gt 0 ]; then
    out="$(awk -v s="${sent}" -v a="$((pa - pb))" 'BEGIN { printf "sent_MB=%.0f accepted_MB=%.0f shed=%.1f%%", s / 1e6, a / 1e6, (s - a) / s * 100 }')"
  else
    out="shed=n/a"
  fi
  local d; d="$(sed -n 's/^m\.ingress_dropped=//p' "${a}" 2>/dev/null | tail -1)"
  [ -n "${d}" ] && [ "${d}" != "n/a" ] && out="${out} ingress_dropped_metric=${d}"
  echo "${out}"
}
ack_proof() {
  local dir="$1" b a env wait uring sb sa
  b="${dir}/${BROKER_VM}.before.txt"; a="${dir}/${BROKER_VM}.after.txt"
  env="$(sed -n 's/^env\.FELIX_ACK_ON_COMMIT=//p' "${b}" 2>/dev/null | tail -1)"
  wait="$(sed -n 's/^env\.FELIX_PUB_INGRESS_WAIT=//p' "${b}" 2>/dev/null | tail -1)"
  uring="$(sed -n 's/^env\.FELIX_STORAGE_IO_URING=//p' "${b}" 2>/dev/null | tail -1)"
  sb="$(sed -n 's/^m\.sync_total=//p' "${b}" 2>/dev/null | tail -1)"; sa="$(sed -n 's/^m\.sync_total=//p' "${a}" 2>/dev/null | tail -1)"
  local line="ack_on_commit=${env:-unset} ingress_wait=${wait:-unset} io_uring=${uring:-unset}"
  [ -n "${sb}" ] && [ -n "${sa}" ] && line="${line} syncs=$((sa - sb))"
  line="${line} $(shed_line "${dir}")"
  echo "${line}" > "${dir}/ack-proof.txt"
  echo "${line}"
}
headline() {
  local dir="$1" a i d c pb
  case "$(basename "${dir}")" in
    l1-*|*-l1-*|*lat-*) echo "$(ackpcts "${dir}"); $(ack_proof "${dir}")"; return ;;
  esac
  read -r a i d c pb <<<"$(cell_nums "${dir}")"
  if [ -z "${a}" ]; then echo "no steady window; $(ackpcts "${dir}"); $(ack_proof "${dir}")"; return; fi
  if [ "${a}" = "!" ]; then echo "NOT VALID: the append counter stayed at zero; see NO_APPEND_COUNTER_REFS; $(ackpcts "${dir}")"; return; fi
  local app="append ${a} MB/s"
  [ "${a}" != - ] || app="no append counter, accepted publish ${pb} MB/s (not bytes on disk)"
  echo "${app}, ingress ${i} MB/s, drops ${d}/s, cores ${c}; $(ackpcts "${dir}"); $(ack_proof "${dir}")"
}
metric() {   # metric <cell> <mem|dur|accepted>: the number the gate compares, empty if the cell is not valid
  local a i d c pb
  read -r a i d c pb <<<"$(cell_nums "${OUT}/cells/$1")"
  [ "${a}" != "!" ] || return 0
  case "$2" in dur) echo "${a}" ;; accepted) echo "${pb}" ;; *) echo "${i}" ;; esac
}

# stop_nats_for_felix: what interleave.sh and nats-latency.sh do before a Felix cell.
stop_nats_for_felix() {
  agent_on "${BROKER_VM}" "systemctl stop nats 2>/dev/null || true
systemctl stop felix-broker
echo trim_at=\$(date +%s)
fstrim -v /data 2>&1 || true" > "${OUT}/system/final-prep.txt" 2>&1 || return 1
  CURRENT_REF=""; CURRENT_OVERRIDES=""
  NATS_ACTIVE=0
}

# prewrite: PREWRITE_GB of large sequential writes with Felix stopped, then deleted, under the same
# watch as a cell. A pause in here is the drives' own.
prewrite() {
  local dir="${OUT}/prewrite" rc=0
  [ "${PREWRITE_GB}" != 0 ] && [ ! -e "${dir}/done" ] || return 0
  stop_if_over $(( PREWRITE_X10 + COST[0] )) "the pre-write and the first cell"
  plog "pre-write: ${PREWRITE_GB} GB to /data"
  rm -rf "${dir}"; mkdir -p "${dir}"
  # The next cell starts the broker again.
  CURRENT_REF=""; CURRENT_OVERRIDES=""
  par_on "${dir}" run "systemctl stop nats 2>/dev/null || true
systemctl stop felix-broker
$(stall_start_cmd prewrite)
mkdir -p /data/prewrite
echo write.from=\$(date +%s.%N)
timeout 780 fio --name=prewrite --directory=/data/prewrite --rw=write --bs=1M --size=$(( PREWRITE_GB * 1000000000 / 4 / 1048576 ))M --numjobs=4 --direct=1 --iodepth=8 --ioengine=libaio --group_reporting --output-format=terse >/dev/null 2>&1 || echo write.failed=1
echo write.to=\$(date +%s.%N)
echo write.bytes=\$(du -sB1 /data/prewrite | cut -f1)
rm -rf /data/prewrite
python3 /usr/local/sbin/felix-stall-watch stop prewrite" "${BROKER_VM}" || rc=1
  fetch_stalls "${dir}" prewrite
  if [ "${rc}" = 0 ] && ! grep -q 'write.failed' "${dir}/${BROKER_VM}.run.txt"; then touch "${dir}/done"; else plog "WARN the pre-write did not finish (see ${dir}); going on"; fi
  plog "pre-write: $(python3 -I "${here}/summarize.py" --prewrite "${dir}" | head -1)"
}

run_entry() {   # 0 ran, 2 already done, 1 could not start
  local name step kind ref benv cenv lg stream p b f sh gens chk flags=() shv durable=0 CELL_SECS="${CELL_SECS}"
  IFS='|' read -r name step kind ref benv cenv lg stream p b f sh gens chk <<<"$1"
  is_done "${name}" && { log "skip ${name} (done)"; return 2; }
  [ "${step}" != smoke ] || [ "${PAUSE_ONLY}" = 1 ] || CELL_SECS="${SMOKE_SECS}"
  [ -z "${RELEASE_SHA}" ] || switch_arm "$(arm_of "${name}")"
  if [ "${NATS_ACTIVE}" = 1 ]; then
    stop_nats_for_felix || { echo "!! ${name}: prep failed; see ${OUT}/system/final-prep.txt" >&2; return 1; }
  fi
  use_lg "${lg}" || { echo "!! ${name}: could not install the ${lg} loadgen" >&2; return 1; }
  # shellcheck disable=SC2086 # benv is a list of KEY=VALUE words
  stage "${ref}" ${benv}
  if [ "${kind}" = lat ]; then
    flags=(--scenario pubsub --stream "${stream}" --payload-bytes "${p}" --fanout 1 --batch 1 --warmup "${LAT_WARMUP}" --total "${LAT_TOTAL}")
  else
    shv="${sh}"; [ "${sh}" = none ] && shv=""
    [ "${f}" = ff ] && f=""
    # shellcheck disable=SC2207 # ingest_flags prints words
    flags=($(SHARDS="${shv}" PAYLOAD="${p}" BATCH="${b}" IN_FLIGHT="${f}" ingest_flags "${stream}" "${KEYS}" "${PER}"))
  fi
  if [ "${stream}" = perf-durable ]; then
    durable=1
    CELL_LOADGEN_ENV="${cenv}" durable_cell "${name}" "${gens}" "${flags[@]}"
  else
    CELL_LOADGEN_ENV="${cenv}" cell "${name}" "${gens}" "${flags[@]}"
  fi
  [ "${durable}" = 0 ] || cp "${OUT}/system/${BROKER_VM}.fresh.txt" "${OUT}/cells/${name}/" 2>/dev/null
  if [ -n "${RELEASE_SHA}" ] || [ "${PAUSE_ONLY}" = 1 ]; then
    ! is_done "${name}" || check_cell "${name}" "${durable}" || die "${name} did not run what it should have (see ${OUT}/cells/${name}/identity.txt)"
  fi
  [ "${chk}" = 0 ] || check_listeners "${chk}" || plog "WARN ${name} listeners != ${chk}"
  return 0
}

# ------------------------------------------------------------- stage 0 gate
gate_check() {
  local s i t m p b fl k lbl nv ov v c by ref line bad=0 incomplete=0 spec name
  # One retry for gate cells that did not finish; a flaky cell should not end the campaign.
  for ((i = 0; i < M; i++)); do
    [ "${PSTEP[i]}" = s0 ] || continue
    name="$(spec_name "${PSPEC[i]}")"
    case "${name}" in s0-profile*) continue ;; esac
    is_done "${name}" || { plog "gate: retrying ${name}"; run_entry "${PSPEC[i]}"; }
  done
  plog "stage0 gate: ${BUILD_SHA:0:8} vs ${P9_SHA:0:8}, fail below -${GATE_PCT}% (median of ${GATE_TRIALS} trials)"
  for s in "${GATE_SHAPES[@]}"; do
    set -- ${s}
    m="$1"; p="$2"; b="$3"; fl="$4"; k="$5"
    lbl="$(shape_label "${m}" "${p}" "${b}" "${fl}" "${k}")"
    nv=""; ov=""; by="${m}"
    # One build without an append counter puts both sides on accepted bytes.
    if [ "${m}" = dur ]; then
      for t in $(seq 1 "${GATE_TRIALS}"); do
        for c in "s0-new-${lbl}-t${t}" "s0-p9-${lbl}-t${t}"; do
          is_done "${c}" || continue
          case "$(cell_nums "${OUT}/cells/${c}")" in
            "- "*) by=accepted ;;
            "! "*) plog "  gate ${c} NOT VALID: the append counter stayed at zero (see NO_APPEND_COUNTER_REFS)" ;;
          esac
        done
      done
    fi
    for t in $(seq 1 "${GATE_TRIALS}"); do
      if is_done "s0-new-${lbl}-t${t}"; then v="$(metric "s0-new-${lbl}-t${t}" "${by}")"; [ -n "${v}" ] && nv="${nv:+${nv},}${v}"; fi
      if is_done "s0-p9-${lbl}-t${t}"; then v="$(metric "s0-p9-${lbl}-t${t}" "${by}")"; [ -n "${v}" ] && ov="${ov:+${ov},}${v}"; fi
    done
    line="$(python3 -I -c '
import sys, statistics as st
lab, new, old, pct, need = sys.argv[1], [float(x) for x in sys.argv[2].split(",") if x], [float(x) for x in sys.argv[3].split(",") if x], float(sys.argv[4]), int(sys.argv[5])
if len(new) < need or len(old) < need:
    print("%s INCOMPLETE (new %d, p9 %d trials)" % (lab, len(new), len(old)))
    sys.exit(2)
n, o = st.median(new), st.median(old)
d = (n / o - 1) * 100 if o else 0.0
print("%s: new %.1f p9 %.1f MB/s, %+.1f%% (new %s, p9 %s)%s" % (lab, n, o, d, "/".join("%.1f" % x for x in new), "/".join("%.1f" % x for x in old), "  SLOWER" if d < -pct else ""))
sys.exit(1 if d < -pct else 0)' "${lbl}" "${nv}" "${ov}" "${GATE_PCT}" "${GATE_TRIALS}")"
    case $? in 0) ;; 2) incomplete=1 ;; *) bad=1 ;; esac
    [ "${by}" = "${m}" ] || line="${line} [both sides accepted publish bytes, not appended: a build has no append counter]"
    plog "  gate ${line}"
  done
  if [ "${bad}" = 1 ] || [ "${incomplete}" = 1 ]; then
    plog "FAIL stage0: $([ "${bad}" = 1 ] && echo "BUILD_SHA more than ${GATE_PCT}% slower than preview.9 on a cell")$([ "${incomplete}" = 1 ] && echo " (incomplete cells)"); deallocating"
    plog DONE
    exit 1
  fi
  plog "stage0 gate PASS"
}

# ------------------------------------------------------------------- NATS
ensure_nats() {
  local need=0 needlat=0 vm
  # agent_on runs under set -e, which skips a failure that is not the last in an
  # && list, so each check is its own command.
  agent_on "${BROKER_VM}" "test -x /usr/local/bin/nats-server; test -s /etc/nats/tls/ca.pem" >/dev/null 2>&1 || need=1
  for vm in "${GENS[@]}"; do
    agent_on "${vm}" "test -x /usr/local/bin/nats; test -s /etc/nats/tls/ca.pem" >/dev/null 2>&1 || need=1
  done
  [ "${SKIP_NATS_LAT}" = 1 ] || agent_on "${GENS[0]}" "test -x /usr/local/bin/nats-latency; grep -q ${BUILD_SHA} /etc/nats/latency.ref" >/dev/null 2>&1 || needlat=1
  if [ "${need}" = 1 ]; then
    plog "NATS not fully installed; nats/install.sh"
    SESSION="${SESSION}" "${here}/nats/install.sh" || return 1
  fi
  if [ "${SKIP_NATS_LAT}" != 1 ] && { [ "${need}" = 1 ] || [ "${needlat}" = 1 ]; }; then
    plog "building nats-latency; nats/install-latency.sh ${BUILD_SHA:0:8}"
    SESSION="${SESSION}" "${here}/nats/install-latency.sh" "${BUILD_SHA}" || return 1
  fi
  NATS_ACTIVE=1
}

best_streams() {   # the stream count with the best default-mode append in the tune cells
  local s best="" bv=0 d v
  for s in ${STREAM_TUNE}; do
    d="${OUT}/cells/nats-stream-tune-default-p256-f64-w16-c16-s${s}-t1"
    [ -e "${d}/done" ] || continue
    v="$(cell_nums "${d}" | awk '{ print $1 }')"
    [ -n "${v}" ] || continue
    if awk -v a="${v}" -v b="${bv}" 'BEGIN { exit !(a > b) }'; then best="${s}"; bv="${v}"; fi
  done
  echo "${best}"
}

watch_cells() {   # watch_cells <block> <rem-after-tenths>: log cells a block finishes
  local d name rest
  while :; do
    sleep 150
    for d in "${OUT}/cells/"*/; do
      name="$(basename "${d}")"
      [ -e "${d}done" ] || continue
      case "${name}" in ab-*|nats-stream-tune-*|felix-lat-*|nats-lat-*) ;; *) continue ;; esac
      grep -qxF "${name}" "${LOGGED}" && continue
      rest=$(( $(block_pending_x10 "$1") + $2 ))
      plog "  ${name}  $(headline "${d}")  ETA $(eta "${rest}")"
      mark_logged "${name}"
    done
  done
}

# block_expected <block>: the cell names a block must finish.
block_expected() {
  local t pr p m st S v="${RELEASE_SHA:+${NEW_ARM}-}"
  case "$1" in
    nats-tune) for st in ${STREAM_TUNE}; do for m in default memory; do echo "nats-stream-tune-${m}-p256-f64-w16-c16-s${st}-t1"; done; done ;;
    nats-ab)
      S="$(cat "${OUT}/final/ab-streams" 2>/dev/null)"; S="${S:-${KEYS}}"
      for t in $(seq 1 "${AB_TRIALS}"); do for pr in ${AB_PAIRS}; do for p in ${AB_PAYLOADS}; do
        echo "ab-felix-${v}${pr}-p${p}-k${KEYS}-t${t}"; echo "ab-nats-${pr}-p${p}-s${S}-t${t}"
      done; done; done ;;
    nats-lat)
      for t in $(seq 1 "${NATS_LAT_TRIALS}"); do for pr in ${LAT_PAIRS}; do for p in ${LAT_PAYLOADS}; do
        [ "${pr}" = core ] || echo "felix-lat-${v}${pr}-p${p}-t${t}"
        echo "nats-lat-${pr}-p${p}-t${t}"
      done; done; done ;;
  esac
}
block_missing() { local n; for n in $(block_expected "$1"); do [ -e "${OUT}/cells/${n}/done" ] || echo "${n}"; done; }

block_exec() {   # one pass of a block's script; the scripts resume from done markers
  local bs
  case "$1" in
    nats-install) ensure_nats || return 1 ;;
    nats-tune)
      ensure_nats || return 1
      STREAM_TUNE="${STREAM_TUNE}" "${here}/nats/stream-tune.sh" || true
      bs="$(best_streams)"
      if [ -n "${bs}" ]; then echo "${bs}" > "${OUT}/final/ab-streams"; plog "NATS stream tune: best ${bs} streams"
      else plog "WARN NATS stream tune gave no usable cell; interleave keeps ${KEYS} streams"; fi ;;
    nats-ab)
      ensure_nats || return 1
      bs="$(cat "${OUT}/final/ab-streams" 2>/dev/null)"
      AB_STREAMS="${bs:-${KEYS}}" AB_PAIRS="${AB_PAIRS}" AB_PAYLOADS="${AB_PAYLOADS}" AB_TRIALS="${AB_TRIALS}" AB_KEYS="${KEYS}" \
        FELIX_LABEL="${RELEASE_SHA:+${NEW_ARM}}" FELIX_BEST_REF="${BUILD_SHA}" FELIX_BEST_ENV="${BASE_B}" FELIX_BEST_CLIENT_ENV="FELIX_MTU_UPPER_BOUND=3872" \
        "${here}/nats/interleave.sh" || true ;;
    nats-lat)
      ensure_nats || return 1
      STEPS="cells" TRIALS="${NATS_LAT_TRIALS}" LAT_PAIRS="${LAT_PAIRS}" LAT_PAYLOADS="${LAT_PAYLOADS}" \
        FELIX_LABEL="${RELEASE_SHA:+${NEW_ARM}}" FELIX_LAT_REF="${BUILD_SHA}" FELIX_LAT_ENV="FELIX_QUIC_LISTENERS=4 ${DUR_PROFILE}" \
        FELIX_LAT_CLIENT_ENV="FELIX_MTU_UPPER_BOUND=3872" \
        "${here}/nats/nats-latency.sh" || true ;;
  esac
}

run_block() {   # run_block <name> <rem-after-tenths>; done only when every expected cell is done
  local name="$1" wpid="" rc=0 miss pass
  case "${name}" in nats-install) ;; *) watch_cells "${name}" "$2" & wpid=$! ;; esac
  for pass in 1 2; do
    run_child block_exec "${name}" || { rc=1; break; }
    miss="$(block_missing "${name}")"
    [ -z "${miss}" ] && break
    plog "WARN ${name} pass ${pass}: missing $(echo "${miss}" | wc -l | tr -d ' ') cells: $(echo "${miss}" | tr '\n' ' ')"
  done
  [ -z "${wpid}" ] || { kill "${wpid}" 2>/dev/null; wait "${wpid}" 2>/dev/null; }
  # Sub-scripts leave NATS up and Felix off; the next Felix cell starts from scratch.
  CURRENT_REF=""; CURRENT_OVERRIDES=""; NATS_ACTIVE=1
  miss="$(block_missing "${name}")"
  if [ "${rc}" = 0 ] && [ -z "${miss}" ]; then touch "${OUT}/final/${name}.done"; return 0; fi
  plog "FAIL ${name}: not done${miss:+; missing $(echo "${miss}" | tr '\n' ' ')}"
  return 1
}

# ----------------------------------------------------------------- the run
setup_session
refresh_client_token || distribute_token || die "client token"
ensure_builds
# A resumed run does not know which arm the last one stopped on.
if [ -n "${RELEASE_SHA}" ] && [ -z "${CURRENT_ARM}" ]; then
  arm="${NEW_ARM}"
  for ((i = 0; i < M; i++)); do
    name="$(spec_name "${PSPEC[i]}")"
    is_done "${name}" || { arm="$(arm_of "${name}")"; break; }
  done
  switch_arm "${arm}"
fi
if [ "${CURRENT_ARM:-${NEW_ARM}}" = "${NEW_ARM}" ]; then
[ "${CURRENT_LG}" = "${LG_NEW}" ] || use_lg "${LG_NEW}" || die "install the new loadgen"
if ! configure "${BUILD_SHA}" ${BASE_B}; then die "configure ${BUILD_SHA:0:8} (is it installed and the label the SHA?)"; fi
fi
agent_on "${BROKER_VM}" "systemctl stop nats 2>/dev/null || true" >/dev/null 2>&1 || true
record_session final-campaign
collect_facts
plog "setup done; builds and facts recorded in ${OUT}"

[ "${PAUSE_ONLY}" = 0 ] || prewrite
cur=""; consec=0; skipstep=0; failed=""
close_step() { [ -z "${cur}" ] || [ -z "${failed}" ] || plog "FAIL step ${cur}: incomplete${failed}"; }
for ((i = 0; i < M; i++)); do
  name="$(spec_name "${PSPEC[i]}")"; step="${PSTEP[i]}"
  if [ "${step}" != "${cur}" ]; then
    close_step
    [ "${cur}" = s0 ] && gate_check
    cur="${step}"; consec=0; skipstep=0; failed=""
    n=0; for ((j = 0; j < M; j++)); do [ "${PSTEP[j]}" = "${step}" ] && n=$((n + 1)); done
    plog "[$((i + 1))/${M}]  STEP ${step} start (${n} plan lines)  ETA $(eta "${REM[i]}")"
  fi
  [ "${skipstep}" = 1 ] && continue
  [ "${step}" = smoke ] || after_smoke
  IFS='|' read -r _ _ kind _ <<<"${PSPEC[i]}"
  if [ "${kind}" = block ]; then
    if is_done "${name}"; then continue; fi
    stop_if_over "${COST[i]}" "${name}"
    [ -z "${RELEASE_SHA}" ] || switch_arm "${NEW_ARM}"
    plog "[$((i + 1))/${M}]  block ${name} start  ETA $(eta "${REM[i]}")"
    if run_block "${name}" "${REM[i + 1]}"; then
      consec=0
      plog "[$((i + 1))/${M}]  block ${name} done  ETA $(eta "${REM[i + 1]}")"
    else
      failed="${failed} ${name}"
      plog "[$((i + 1))/${M}]  FAIL block ${name}  ETA $(eta "${REM[i + 1]}")"
    fi
    continue
  fi
  is_done "${name}" || stop_if_over "${COST[i]}" "${name}"
  run_entry "${PSPEC[i]}"; rc=$?
  [ "${rc}" = 2 ] && continue
  if is_done "${name}"; then
    consec=0
    plog "[$((i + 1))/${M}]  ${name}  $(headline "${OUT}/cells/${name}")  ETA $(eta "${REM[i + 1]}")"
    mark_logged "${name}"
  else
    if [ "${step}" = smoke ]; then
      plog "retry ${name}"
      run_entry "${PSPEC[i]}"
      is_done "${name}" || smoke_died "${name}"
      continue
    fi
    consec=$((consec + 1)); failed="${failed} ${name}"
    plog "[$((i + 1))/${M}]  FAIL ${name}  incomplete (see ${OUT}/cells/${name})  ETA $(eta "${REM[i + 1]}")"
    if [ "${consec}" -ge 3 ]; then
      plog "FAIL ${step}: 3 cells in a row failed; skipping the rest of the step"
      skipstep=1
    fi
  fi
done
close_step
[ "${cur}" = s0 ] && gate_check

# One more try at plan lines that did not finish.
retried=0
for ((i = 0; i < M && retried < 12; i++)); do
  name="$(spec_name "${PSPEC[i]}")"
  IFS='|' read -r _ _ kind _ <<<"${PSPEC[i]}"
  [ "${kind}" = block ] && continue
  is_done "${name}" && continue
  stop_if_over 150 "retrying ${name}"
  retried=$((retried + 1))
  plog "retry ${name}"
  run_entry "${PSPEC[i]}"
  is_done "${name}" && plog "  ${name}  $(headline "${OUT}/cells/${name}")"
done

# NATS leaves the broker running NATS; hand it back to Felix at the build so the VM ends as it began.
if [ "${NATS_ACTIVE}" = 1 ]; then stop_nats_for_felix || true; fi
python3 "${here}/summarize.py" "${OUT}" || true
missing="$(unfinished_pairs)"
[ -z "${missing}" ] || die "baseline pairs incomplete: ${missing}; re-run to finish them"
plog "DONE"
