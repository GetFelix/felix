#!/usr/bin/env bash
# Raft vs hybrid parity matrix on three boxes: the GCP build boxes (felix-build-1..3,
# us-central1-a) by default, or three Azure VMs with PARITY_PROVIDER=azure (see hosts.sh and
# azure.sh, which sets that up). One binary on both sides; FELIX_SHARD_ENGINE
# picks the engine. See docs/perf-raft-parity.md for how to read the result.
#
# Every cell, on each side, in each round gets a fresh cluster: a control plane
# (in memory, dev tokens) on box 1, brokers with their own data dirs under
# /mnt/build/raft-parity/run/, one stream, one measurement, then everything is
# stopped and wiped. Odd rounds run hybrid first, even rounds Raft first, and
# the two sides of a cell run back to back.
#
# The generator rotates over the boxes by round (use ROUNDS as a multiple of 6 so hybrid and Raft each go first equally often);
# both sides of a round use the same one. A single node cell runs its broker on
# box 2 and its generator on box 3. While it runs it holds all four build slots
# on every box, and refuses to start unless every box is quiet.
#
#   scripts/perf/raft-parity/build.sh       # once per revision (on Azure: azure.sh build)
#   scripts/perf/raft-parity/run.sh         # the whole matrix
#   scripts/perf/raft-parity/run.sh --smoke # one round, one cheap cell, one box
#
# Settings (environment):
#   ROUNDS=3 (6 balances order)
#   CELLS="..."   cell ids, default all (see summarize.py); names are
#                 <single|rf3>-<oncommit|quorum|leader>-<lat|tput>, rf3-failover,
#                 rf3-kafka, rf3-mqtt, rf3-mqtt-lat, rf3-fanout, rf3-fanout-tput, and the read cells
#                 rf3-kafka-tail, rf3-mqtt-tail, rf3-resume, rf3-follower-tail, and
#                 rf3-idle-tput (rf3-oncommit-tput plus IDLE_GROUPS idle groups; single-resume
#                 is a one-node check of the resume loop; it is not in the default list)
#   BOXES="1 2 3" the first holds the control plane. A smoke run uses one.
#   SECS=60 LAT_SECS=30 FAIL_SECS=40 PAYLOAD=1024 BATCH=16 PUBLISHERS=8 IN_FLIGHT=4
#   LAT_PUBLISHERS=1 SHARDS=6 KEYS=$((SHARDS*8)) FANOUT=4 FANOUT_TOTAL=200000 FANOUT_RATE=10000
#   rf3-fanout holds its publisher at FANOUT_RATE records/s and gates delivery latency.
#   Unpaced, the publisher outruns both engines: they shed most publishes at ingress and the
#   subscribers lag and replay, so the delivery p99 measures the backlog, not the delivery path
#   (docs/perf-investigation-fanout-p99.md). rf3-fanout-tput is the unpaced run and gates
#   delivered throughput only. A baseline needs build.sh to give its loadgen --rate.
#   KAFKA_RECORDS=1000000 MQTT_CONNS=8 MQTT_WINDOW=64
#   rf3-mqtt: MQTT 3.1.1 QoS 1, MQTT_WINDOW unacknowledged per connection, each connection
#   authenticated (tenant as username, the client token as password) so a publish for a
#   shard another broker leads is forwarded; an anonymous connection is closed instead.
#   rf3-mqtt-lat: one authenticated connection on the shard leader (one shard), one QoS 1
#   publish in flight, PAYLOAD bytes, for LAT_SECS; publish-to-PUBACK p50/p99/p999.
#   TAIL_SECS=30 TAIL_PUBLISHERS=4 TAIL_IN_FLIGHT=4 (the MQTT publisher uses MQTT_WINDOW) KAFKA_TAIL_RATE=15000 MQTT_TAIL_RATE=15000
#   read cells: the window, and a background publisher held to KAFKA_TAIL_RATE records/s (the
#   same rate for the Kafka producer and the Felix publisher; MQTT_TAIL_RATE for the MQTT one)
#   for exactly that window. A cell fails if either engine publishes under 95% of it, if the
#   publisher fails a send, or if it does not finish. 15000 because Raft's Kafka produce on
#   one shard holds about 17000 (#2704). rf3-mqtt-tail's TAIL_SUBS subscribers sit on the
#   shard leader (a broker serves a SUBSCRIBE only for a shard it leads) at QoS 1.
#   Broker CPU: every cell except rf3-failover reads each broker's utime+stime from /proc
#   before and after the measured window, on all brokers; summarize.py divides by the messages
#   the loadgen counted and gates Raft within 10% of hybrid.
#   RESUME_SPAN=100 RESUME_WORKERS=4 TAIL_SUBS=4 RESUME_HISTORY=20000
#                 records per resume, resume loops, follower subscribers, records prefilled
#                 before a resume cell measures (offsets are drawn from them)
#   SIDES="raft baseline"   the sides to run, per cell and round. "baseline" measures
#                 the release build (needs `BASELINE_REF=v0.7.2 build.sh` first): the
#                 release's broker and control plane, hybrid by construction, with the current
#                 loadgen. The order of the sides rotates by round, so ROUNDS a multiple of 6
#                 balances it for two sides or three.
#   BASELINE_REF=v0.7.2   the tag build.sh built, named in the results (default v0.7.2)
#   BASELINE_NA="..."   cell ids the baseline cannot run; recorded as n/a, not failed (default none)
#   ONLY_SIDE=raft|baseline   one engine only (a harness check, not a comparison)
#   IDLE_GROUPS=2000 IDLE_SHARDS=10 IDLE_BATCH=200 IDLE_BATCH_WAIT_SECS=180 IDLE_SETTLE_SECS=30
#                 rf3-idle-tput: groups (shards) created on the same brokers that no publisher
#                 touches, IDLE_SHARDS per stream, created IDLE_BATCH groups at a time. Each batch
#                 must have leaders (and, on Raft, an open member on every broker) within
#                 IDLE_BATCH_WAIT_SECS before the next starts; the cell fails if one does not.
#                 IDLE_PROBE_SECS (180) is how long the busy stream may take to accept a
#                 first publish after that; the cell fails with idle-not-publishable if not.
#                 IDLE_SETTLE_SECS of quiet follow the last batch, then the same window as
#                 rf3-oncommit-tput. The formation time is recorded. IDLE_GROUPS=0 is plain cell 2.
#   SLOT_WAIT_SECS=3600 QUIET_WAIT_SECS=300
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=hosts.sh
. "$here/hosts.sh"
R=/mnt/build/raft-parity

SMOKE=0
[ "${1:-}" = --smoke ] && SMOKE=1
if [ "$SMOKE" = 1 ]; then
  : "${ROUNDS:=1}" "${CELLS:=single-oncommit-lat single-oncommit-tput}" "${SECS:=15}" "${LAT_SECS:=15}"
  : "${BOXES:=${SMOKE_BOX:-3}}"
fi
: "${BOXES:=1 2 3}" "${ROUNDS:=3}"
: "${SECS:=60}" "${LAT_SECS:=30}" "${FAIL_SECS:=40}"
: "${PAYLOAD:=1024}" "${BATCH:=16}" "${PUBLISHERS:=8}" "${IN_FLIGHT:=4}" "${LAT_PUBLISHERS:=1}" "${SHARDS:=6}"
: "${KEYS:=$((SHARDS * 8))}" "${FANOUT:=4}" "${FANOUT_TOTAL:=200000}" "${FANOUT_RATE:=10000}"
: "${KAFKA_RECORDS:=1000000}" "${MQTT_CONNS:=8}" "${MQTT_WINDOW:=64}"
: "${TAIL_SECS:=30}" "${TAIL_PUBLISHERS:=4}" "${TAIL_IN_FLIGHT:=4}" "${KAFKA_TAIL_RATE:=15000}" "${MQTT_TAIL_RATE:=15000}" "${RESUME_HISTORY:=20000}" "${RESUME_SPAN:=100}" "${RESUME_WORKERS:=4}" "${TAIL_SUBS:=4}"
: "${SIDES:=raft baseline}" "${BASELINE_REF:=v0.7.2}" "${BASELINE_NA:=}"
: "${SLOT_WAIT_SECS:=3600}" "${QUIET_WAIT_SECS:=300}" "${SETTLE_SECS:=10}" "${REPL_WAIT_SECS:=180}" "${RAFT_OPEN_WAIT_SECS:=30}"
: "${IDLE_GROUPS:=2000}" "${IDLE_SHARDS:=10}" "${IDLE_BATCH:=200}" "${IDLE_BATCH_WAIT_SECS:=180}" "${IDLE_SETTLE_SECS:=30}" "${IDLE_PROBE_SECS:=180}"
for v in IDLE_GROUPS IDLE_SHARDS IDLE_BATCH IDLE_BATCH_WAIT_SECS IDLE_SETTLE_SECS IDLE_PROBE_SECS; do
  [[ "${!v}" =~ ^[0-9]+$ ]] || { echo "!! $v must be a whole number" >&2; exit 2; }
done
[ "$IDLE_SHARDS" -ge 1 ] && [ "$IDLE_BATCH" -ge 1 ] || { echo "!! IDLE_SHARDS and IDLE_BATCH must be at least 1" >&2; exit 2; }
if [ -z "${CELLS:-}" ]; then
  CELLS=""
  for topo in single rf3; do for mode in oncommit quorum leader; do
    CELLS="$CELLS $topo-$mode-lat $topo-$mode-tput"
  done; done
  CELLS="$CELLS rf3-failover rf3-kafka rf3-mqtt rf3-mqtt-lat rf3-fanout rf3-fanout-tput rf3-kafka-tail rf3-mqtt-tail rf3-resume rf3-follower-tail rf3-idle-tput"
fi
MAX_HOLD_SECS=$(( 3600 + ROUNDS * 40 * 600 ))

RUNID=$(date -u +%Y%m%dT%H%M%SZ)$([ "$SMOKE" = 1 ] && echo -smoke || true)
OUT=${OUT:-${PARITY_STATE:-/Volumes/External/worktrees/.scratch/raft-parity}/runs/$RUNID}
mkdir -p "$OUT/cells"
exec > >(tee -a "$OUT/run.log") 2>&1 < /dev/null

read -ra BOXES <<< "$BOXES"
read -ra SIDE_LIST <<< "${ONLY_SIDE:-$SIDES}"
WANT_BASELINE=0
for sd in "${SIDE_LIST[@]}"; do
  case "$sd" in
    raft) ;;
    baseline) WANT_BASELINE=1 ;;
    # The hybrid was removed: this tree's broker refuses FELIX_SHARD_ENGINE=hybrid.
    hybrid) echo "!! side hybrid: the hybrid engine was removed; compare raft with baseline" >&2; exit 2 ;;
    *) echo "!! unknown side $sd" >&2; exit 2 ;;
  esac
done
CP_BOX=${BOXES[0]}
log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*"; }
raw() { host_raw "$@"; }
on() { local b=$1; shift; raw "$b" "bash $R/node.sh $*"; }
IP=(); MT=()
for b in "${BOXES[@]}"; do
  read -r st ip mt < <(host_info "$b")
  [ "$st" = RUNNING ] || { echo "!! $(host_name "$b") is not running; start it first" >&2; exit 1; }
  IP[$b]=$ip; MT[$b]=$mt
  # A box that just (re)started can answer ssh before its disk is mounted writable.
  ok=0
  for _ in $(seq 1 60); do
    raw "$b" "test -w /mnt/build" 2>/dev/null && { ok=1; break; }
    sleep 5
  done
  [ "$ok" = 1 ] || { echo "!! $(host_name "$b"): /mnt/build is not writable after 5 min" >&2; exit 1; }
done

# --- the binary, the same on every box -------------------------------------------
for b in "${BOXES[@]}"; do
  raw "$b" "mkdir -p $R/hold $R/run && cat > $R/node.sh" < "$here/node.sh"
done
# Nothing from an earlier run may survive into this one: stop what its pid files name, delete
# its run directories, and refuse to start if a perf process is still alive. CLEAN_RUNS=0 skips it; on by default only on Azure.
# Azure only: the GCP boxes are shared with other lanes, whose processes this would trip over.
if [ "${CLEAN_RUNS:-$([ "$PARITY_PROVIDER" = azure ] && echo 1 || echo 0)}" = 1 ]; then
  for b in "${BOXES[@]}"; do on "$b" clean-runs || { echo "!! $(host_name "$b") is not clean" >&2; exit 1; }; done
fi
sums=""
for b in "${BOXES[@]}"; do
  s=$(raw "$b" "cd $R/bin 2>/dev/null && sha256sum -c --quiet SHA256SUMS >&2 && cat REV SHA256SUMS") \
    || { echo "!! $(host_name "$b") has no intact $R/bin; run build.sh" >&2; exit 1; }
  [ -z "$sums" ] || [ "$s" = "$sums" ] || { echo "!! $(host_name "$b") has different binaries; run build.sh" >&2; exit 1; }
  sums=$s
done
bsums=""
if [ "$WANT_BASELINE" = 1 ]; then
  for b in "${BOXES[@]}"; do
    s=$(raw "$b" "cd $R/bin-baseline 2>/dev/null && sha256sum -c --quiet SHA256SUMS >&2 && cat REV SHA256SUMS") \
      || { echo "!! $(host_name "$b") has no intact $R/bin-baseline; run BASELINE_REF=$BASELINE_REF build.sh" >&2; exit 1; }
    [ -z "$bsums" ] || [ "$s" = "$bsums" ] || { echo "!! $(host_name "$b") has different baseline binaries; run build.sh" >&2; exit 1; }
    bsums=$s
  done
  case "$(echo "$bsums" | head -1)" in "$BASELINE_REF "*) ;; *) echo "!! $R/bin-baseline holds $(echo "$bsums" | head -1), not $BASELINE_REF" >&2; exit 1 ;; esac
fi
case " $CELLS " in *-kafka*)
  # Download once on the first box, relay the tarball to the rest.
  on "${BOXES[0]}" kafka-install
  kc=/mnt/build/kafka-cache
  for b in "${BOXES[@]:1}"; do
    raw "$b" "ls $kc/*.tgz >/dev/null 2>&1" || {
      raw "$b" "mkdir -p $kc"
      for f in $(raw "${BOXES[0]}" "ls $kc"); do
        raw "${BOXES[0]}" "cat $kc/$f" | raw "$b" "cat > $kc/$f"
      done
    }
    on "$b" kafka-install
  done ;; esac
{
  echo "runid $RUNID"
  echo "rev $(echo "$sums" | head -1)"
  echo "$sums" | tail -n +2 | sed 's/^/sha256 /'
  if [ "$WANT_BASELINE" = 1 ]; then
    echo "baseline_ref $BASELINE_REF"
    echo "baseline_rev $(echo "$bsums" | head -1)"
    echo "$bsums" | tail -n +2 | sed 's/^/baseline_sha256 /'
    echo "baseline_na ${BASELINE_NA:-none}"
  fi
  for b in "${BOXES[@]}"; do
    echo "box$b ${IP[$b]} ${MT[$b]} $(on "$b" sysinfo)"
  done
  echo "control plane on $(host_name "$CP_BOX")"
  echo "config SIDES=\"${ONLY_SIDE:-$SIDES}\" ROUNDS=$ROUNDS CELLS=\"$(echo $CELLS)\" SECS=$SECS LAT_SECS=$LAT_SECS FAIL_SECS=$FAIL_SECS PAYLOAD=$PAYLOAD BATCH=$BATCH PUBLISHERS=$PUBLISHERS IN_FLIGHT=$IN_FLIGHT LAT_PUBLISHERS=$LAT_PUBLISHERS SHARDS=$SHARDS KEYS=$KEYS FANOUT=$FANOUT FANOUT_TOTAL=$FANOUT_TOTAL FANOUT_RATE=$FANOUT_RATE KAFKA_RECORDS=$KAFKA_RECORDS MQTT_CONNS=$MQTT_CONNS MQTT_WINDOW=$MQTT_WINDOW TAIL_SECS=$TAIL_SECS TAIL_PUBLISHERS=$TAIL_PUBLISHERS TAIL_IN_FLIGHT=$TAIL_IN_FLIGHT KAFKA_TAIL_RATE=$KAFKA_TAIL_RATE MQTT_TAIL_RATE=$MQTT_TAIL_RATE RESUME_HISTORY=$RESUME_HISTORY RESUME_SPAN=$RESUME_SPAN RESUME_WORKERS=$RESUME_WORKERS TAIL_SUBS=$TAIL_SUBS IDLE_GROUPS=$IDLE_GROUPS IDLE_SHARDS=$IDLE_SHARDS IDLE_BATCH=$IDLE_BATCH IDLE_BATCH_WAIT_SECS=$IDLE_BATCH_WAIT_SECS IDLE_SETTLE_SECS=$IDLE_SETTLE_SECS"
} | tee "$OUT/run.env"

# --- reservation -----------------------------------------------------------------
CUR=""
LGPID=""
cleanup() {
  set +e
  # Our own background ssh (by PID); `stop` below kills the remote loadgen, Kafka tool
  # and brokers through the pid files node.sh wrote, never by name.
  [ -z "$LGPID" ] || kill "$LGPID" 2>/dev/null
  if [ -n "$CUR" ]; then
    for b in "${BOXES[@]}"; do on "$b" stop "$CUR"; on "$b" wipe "$CUR"; done
  fi
  for b in "${BOXES[@]}"; do on "$b" release "$RUNID" >/dev/null 2>&1; done
  log "released the build slots"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
trap 'exit 143' HUP

for b in "${BOXES[@]}"; do
  raw "$b" "setsid nohup bash $R/node.sh hold $RUNID $SLOT_WAIT_SECS $MAX_HOLD_SECS > $R/hold/$RUNID.log 2>&1 < /dev/null &"
done
log "waiting for all 4 build slots on each box (lanes' remote.sh jobs queue behind this run)"
deadline=$(( $(date +%s) + SLOT_WAIT_SECS + 60 ))
while :; do
  states=""; held=""
  for b in "${BOXES[@]}"; do states="$states $(on "$b" hold-state "$RUNID")"; held="$held held"; done
  case "$states" in *timeout*|*released*) echo "!! could not hold the slots:$states" >&2; exit 1 ;; esac
  [ "$states" = "$held" ] && break
  [ "$(date +%s)" -lt "$deadline" ] || { echo "!! slots not held in time:$states" >&2; exit 1; }
  sleep 10
done
log "slots held"

# wait_quiet <start|cell>: no TLC or builds on any box. At the start the 1 min load must
# also be under 1. Between cells the previous cluster's load is still decaying, so the
# gate there is the runnable count right now (the probe itself is one or two of them).
wait_quiet() {
  local mode=$1 deadline=$(( $(date +%s) + QUIET_WAIT_SECS )) quiet b q
  while :; do
    quiet=1; report=""
    for b in "${BOXES[@]}"; do
      q=$(on "$b" quiet); report="$report box$b:$q"
      echo "$q" | awk -F'[= ]' -v m="$mode" '{ ok = ($4 == 0) && (m == "start" ? $2 < 1 : $6 <= 3); exit !ok }' || quiet=0
    done
    [ "$quiet" = 1 ] && return 0
    if [ "$(date +%s)" -ge "$deadline" ]; then
      echo "!! boxes not quiet ($mode):$report" >&2; return 3
    fi
    log "waiting for quiet ($mode):$report"; sleep 20
  done
}
wait_quiet start || exit 3
log "quiet:$report"
echo "quiet_at_start $report" >> "$OUT/run.env"

# --- one cell --------------------------------------------------------------------
# cell_shape <id>: sets TOPO CONS FSYNC KIND RF NSHARDS MOUNT STREAM_NAME IDLE
cell_shape() {
  MOUNT="" STREAM_NAME=bench NSHARDS=$SHARDS IDLE=0
  case "$1" in
    # Cell 2 (rf3-oncommit-tput) with idle groups on the same brokers.
    rf3-idle-tput) TOPO=rf3 CONS=Quorum FSYNC=on_commit KIND=ingest-tput IDLE=$IDLE_GROUPS ;;
    # The read cells run on one shard so an offset or a follower means one thing,
    # and the kafka-tail consumer reads partition 0 only.
    single-resume|rf3-resume) TOPO=${1%%-*} CONS=Quorum FSYNC=on_commit KIND=resume NSHARDS=1 ;;
    rf3-follower-tail) TOPO=rf3 CONS=Quorum FSYNC=on_commit KIND=follower-tail NSHARDS=1 ;;
    rf3-mqtt-tail) TOPO=rf3 CONS=Quorum FSYNC=on_commit KIND=mqtt-tail STREAM_NAME=mbench MOUNT="bench/" NSHARDS=1 ;;
    rf3-mqtt-lat) TOPO=rf3 CONS=Quorum FSYNC=on_commit KIND=mqtt-lat STREAM_NAME=mbench MOUNT="bench/" NSHARDS=1 ;;
    rf3-kafka-tail) TOPO=rf3 CONS=Quorum FSYNC=on_commit KIND=kafka-tail STREAM_NAME=kbench NSHARDS=1 ;;
    # Ahead of the rf3-*-tput pattern below, which would read "fanout" as a mode.
    rf3-fanout|rf3-fanout-tput) TOPO=rf3 CONS=Quorum FSYNC=on_commit KIND=pubsub ;;
    single-*|rf3-*-lat|rf3-*-tput) TOPO=${1%%-*}; local rest=${1#*-}; local mode=${rest%%-*} prof=${rest#*-}
      case "$mode" in
        oncommit) CONS=Quorum FSYNC=on_commit ;;
        quorum) CONS=Quorum FSYNC=periodic ;;
        leader) CONS=Leader FSYNC=periodic ;;
        *) echo "!! unknown cell $1" >&2; exit 2 ;;
      esac
      case "$prof" in lat) KIND=ingest-lat ;; tput) KIND=ingest-tput ;; *) echo "!! unknown cell $1" >&2; exit 2 ;; esac ;;
    rf3-failover) TOPO=rf3 CONS=Quorum FSYNC=on_commit KIND=failover NSHARDS=1 ;;
    rf3-kafka) TOPO=rf3 CONS=Quorum FSYNC=on_commit KIND=kafka STREAM_NAME=kbench ;;
    rf3-mqtt) TOPO=rf3 CONS=Quorum FSYNC=on_commit KIND=mqtt STREAM_NAME=mbench MOUNT="bench/" ;;
    *) echo "!! unknown cell $1" >&2; exit 2 ;;
  esac
  if [ "$TOPO" = single ]; then RF=1; else RF=3; fi
}

# The broker's CPU over the measured window (see node.sh cpu). Call cpu_before just before the
# measuring command (with the --start-at time when the window opens then, so the idle wait
# before it is not counted) and cpu_after once it has returned. The files sit in the cell
# directory; summarize.py reads them. A killed broker (rf3-failover) has no pid to read.
cpu_before() { # [unix-secs]
  CPU_PIDS=()
  for b in "${brokers[@]}"; do
    if [ -n "${1:-}" ]; then
      on "$b" cpu-at "$dir" "$1" > "$loc/cpu-before-box$b.txt" 2>&1 &
      CPU_PIDS+=($!)
    else
      on "$b" cpu "$dir" > "$loc/cpu-before-box$b.txt" 2>&1 || true
    fi
  done
}
cpu_after() {
  [ "${#CPU_PIDS[@]}" -eq 0 ] || wait "${CPU_PIDS[@]}" || true
  CPU_PIDS=()
  for b in "${brokers[@]}"; do on "$b" cpu "$dir" > "$loc/cpu-after-box$b.txt" 2>&1 || true; done
}

pick() { # <n> <fallback>: the n-th box of BOXES, or the fallback box
  local n=$1; echo "${BOXES[$n]:-${BOXES[0]}}"
}

# run_cell <round> <cell> <side>
run_cell() {
  local r=$1 cell=$2 side=$3 name dir loc b i st e args limit lg lead killed="" bb brokers=()
  name="r$r-$cell-$side"; dir="$R/run/$RUNID/$name"; loc="$OUT/cells/$name"; mkdir -p "$loc"
  cell_shape "$cell"
  CUR=$dir
  if [ "$TOPO" = single ]; then
    brokers=("$(pick 1)"); lg=$(pick 2)
  else
    brokers=("${BOXES[@]}"); lg=${BOXES[$(( (r - 1) % ${#BOXES[@]} ))]}
  fi
  log "== $name: $KIND, $CONS, fsync $FSYNC, rf $RF, brokers on ${brokers[*]}, loadgen on $(host_name "$lg")"
  for b in "${BOXES[@]}"; do on "$b" touch "$RUNID"; done
  wait_quiet cell || exit 3
  echo "$report" > "$loc/quiet.txt"
  status=ok
  # A cell the release cannot run is n/a: no cluster, no number, and not a failure.
  if [ "$side" = baseline ]; then
    case " $BASELINE_NA " in *" $cell "*)
      printf '%s\t%s\t%s\t%s\t%s\n' "$r" "$cell" "$side" "$lg" na >> "$OUT/cells.tsv"
      log "   $name: n/a on $BASELINE_REF"; CUR=""; return 0 ;; esac
  fi
  { on "$CP_BOX" cp "$dir" "$side" && on "$CP_BOX" seed "$dir" 3; } > "$loc/setup.txt" 2>&1 || status=setup-failed
  if [ "$status" = ok ]; then
    for b in "${brokers[@]}"; do
      raw "$CP_BOX" "cat $dir/tokens/node-$b.jwt" | on "$b" put "$dir/node.jwt"
      raw "$CP_BOX" "cat $dir/tokens/node-$b.refresh" | on "$b" put "$dir/node.refresh"
    done
    [ "$lg" = "$CP_BOX" ] || raw "$CP_BOX" "cat $dir/tokens/client.jwt" | on "$lg" put "$dir/tokens/client.jwt"
    local pids=()
    for b in "${brokers[@]}"; do
      on "$b" broker "$dir" "$b" "${IP[$CP_BOX]}" "$side" "$FSYNC" > "$loc/start-box$b.txt" 2>&1 &
      pids+=($!)
    done
    for i in "${pids[@]}"; do wait "$i" || status=broker-start-failed; done
  fi
  if [ "$status" = ok ]; then
    on "$CP_BOX" stream "$dir" "$STREAM_NAME" "$NSHARDS" "$CONS" "$RF" "$MOUNT" >> "$loc/setup.txt" 2>&1 || status=stream-failed
  fi
  if [ "$status" = ok ]; then
    status=not-replicated
    for ((i = 0; i < REPL_WAIT_SECS; i += 3)); do
      st=$(on "$CP_BOX" repl "$dir" 2>/dev/null || true)
      case "$st" in "under=0 shards=$NSHARDS "*) status=ok; break ;; esac
      sleep 3
    done
    echo "$st" > "$loc/replication.txt"
  fi
  # The engine check: the broker's own environment, and the Raft marker that only
  # a Raft member writes into its shard directory.
  if [ "$status" = ok ]; then
    # The repl check reads placement leaders; a Raft member opens (and writes its
    # marker) a moment later, so poll the raft side until the markers exist.
    local t0=$SECONDS
    for b in "${brokers[@]}"; do
      e=$(on "$b" engine "$dir")
      if [ "$side" = raft ]; then
        while :; do
          n=${e#*raft_dirs=}; n=${n%% *}
          case "$e" in "env=raft raft_dirs="*) [ "$n" -ge "$NSHARDS" ] && break ;; esac
          [ $((SECONDS - t0)) -lt "$RAFT_OPEN_WAIT_SECS" ] || break
          sleep 0.5; e=$(on "$b" engine "$dir")
        done
      fi
      echo "box$b before $e" >> "$loc/engine.txt"
      case "$side:$e" in
        hybrid:"env=hybrid raft_dirs=0 alive=1") ;;
        baseline:"env= raft_dirs=0 alive=1") ;;
        raft:"env=raft raft_dirs="*" alive=1")
          n=${e#*raft_dirs=}; n=${n%% *}
          [ "$n" -ge "$NSHARDS" ] || status=engine-mismatch ;;
        *) status=engine-mismatch ;;
      esac
    done
    [ "$side" != raft ] || [ "$status" != ok ] || echo "raft members open after $((SECONDS - t0)) s" >> "$loc/engine.txt"
  fi
  # Idle groups: streams nothing publishes to, created in bounded batches, each waited on
  # until it has leaders, so the window opens on a settled cluster. Both engines go through
  # the same calls. Formation time is the first batch to the last leader.
  if [ "$status" = ok ] && [ "$IDLE" -gt 0 ]; then
    local made=0 idx=0 total=$NSHARDS nb=0 t_idle=$SECONDS this full part w ready
    while [ "$made" -lt "$IDLE" ]; do
      this=$(( IDLE - made < IDLE_BATCH ? IDLE - made : IDLE_BATCH ))
      full=$(( this / IDLE_SHARDS )); part=$(( this % IDLE_SHARDS ))
      if [ "$full" -gt 0 ]; then
        on "$CP_BOX" idle "$dir" $((idx + 1)) $((idx + full)) "$IDLE_SHARDS" "$CONS" "$RF" >> "$loc/idle-create.txt" 2>&1 || { status=idle-create-failed; break; }
        idx=$((idx + full))
      fi
      if [ "$part" -gt 0 ]; then
        on "$CP_BOX" idle "$dir" $((idx + 1)) $((idx + 1)) "$part" "$CONS" "$RF" >> "$loc/idle-create.txt" 2>&1 || { status=idle-create-failed; break; }
        idx=$((idx + 1))
      fi
      made=$((made + this)); total=$((total + this)); nb=$((nb + 1))
      ready=0; st=
      for ((w = 0; w < IDLE_BATCH_WAIT_SECS; w += 3)); do
        st=$(on "$CP_BOX" repl "$dir" 2>/dev/null || true)
        case "$st" in "under=0 shards=$total "*) case "$st" in *none:*) ;; *) ready=1 ;; esac ;; esac
        if [ "$ready" = 1 ] && [ "$side" = raft ]; then
          for b in "${brokers[@]}"; do
            e=$(on "$b" engine "$dir" 2>/dev/null || true); n=${e#*raft_dirs=}; n=${n%% *}
            [ "$n" -ge "$total" ] || ready=0
          done
        fi
        [ "$ready" = 1 ] && break
        sleep 3
      done
      echo "batch $nb: $made idle groups, $total shards, ready=$ready after $((SECONDS - t_idle)) s: $st" >> "$loc/idle.txt"
      [ "$ready" = 1 ] || { status=idle-not-formed; break; }
    done
    if [ "$status" = ok ]; then
      echo "idle_groups=$IDLE streams=$idx batches=$nb form_secs=$((SECONDS - t_idle))" >> "$loc/idle.txt"
      sleep "$IDLE_SETTLE_SECS"
    fi
  fi
  if [ "$status" = ok ]; then
    sleep "$SETTLE_SECS"
    local lgbrokers="" kafka_boot="" mqtt_addrs=""
    for b in "${brokers[@]}"; do
      lgbrokers="$lgbrokers,${IP[$b]}:15000"; kafka_boot="$kafka_boot,${IP[$b]}:19092"; mqtt_addrs="$mqtt_addrs,${IP[$b]}:11883"
    done
    lgbrokers=${lgbrokers#,}; kafka_boot=${kafka_boot#,}; mqtt_addrs=${mqtt_addrs#,}
    local common="--brokers $lgbrokers --environment $PARITY_ENV-$side --stream $STREAM_NAME"
    # With idle groups, the busy stream must take a publish before the window opens, the same
    # probe on both sides. A release whose loadgen does not retry a still-opening shard would
    # otherwise burn its window on refusals. The last output is kept either way.
    if [ "$IDLE" -gt 0 ]; then
      status=idle-not-publishable
      for ((w = 0; w < IDLE_PROBE_SECS; w += 5)); do
        if on "$lg" loadgen "$dir" 120 $common --scenario ingest --payload-bytes $PAYLOAD --batch $BATCH \
            --concurrency 1 --in-flight 1 --total 64 --keys $KEYS --shards $NSHARDS --cluster > "$loc/probe.txt" 2>&1; then
          status=ok; break
        fi
        sleep 5
      done
      echo "probe: $status after about $w s" >> "$loc/idle.txt"
    fi
    case "$KIND" in
      ingest-tput)
        args="--scenario ingest --payload-bytes $PAYLOAD --batch $BATCH --concurrency $PUBLISHERS --in-flight $IN_FLIGHT --duration-secs $SECS --keys $KEYS --shards $NSHARDS --cluster"
        limit=$((SECS + 240)) ;;
      ingest-lat)
        args="--scenario ingest --payload-bytes $PAYLOAD --batch 1 --concurrency $LAT_PUBLISHERS --in-flight 1 --duration-secs $LAT_SECS --keys $KEYS --shards $NSHARDS --cluster"
        limit=$((LAT_SECS + 240)) ;;
      mqtt-lat)
        # One connection straight to the shard's leader, so the number is the engine's and
        # not the forwarding hop (rf3-mqtt covers that path).
        lead=$(on "$CP_BOX" repl "$dir" | sed -n 's/.*leaders=broker-\([0-9]*\):.*/\1/p')
        [ -n "$lead" ] || status=no-leader
        args="--scenario mqtt-publish --payload-bytes $PAYLOAD --concurrency 1 --in-flight 1 --duration-secs $LAT_SECS --mqtt-addrs ${IP[${lead:-0}]:-none}:11883 --mqtt-topic-prefix bench/"
        limit=$((LAT_SECS + 240)) ;;
      pubsub)
        args="--scenario pubsub --payload-bytes $PAYLOAD --batch $BATCH --fanout $FANOUT --warmup 2000 --total $FANOUT_TOTAL"
        [ "$cell" = rf3-fanout ] && args="$args --rate $FANOUT_RATE"
        limit=900 ;;
      mqtt)
        args="--scenario mqtt-publish --payload-bytes $PAYLOAD --concurrency $MQTT_CONNS --in-flight $MQTT_WINDOW --duration-secs $SECS --mqtt-addrs $mqtt_addrs --mqtt-topic-prefix bench/"
        limit=$((SECS + 240)) ;;
      resume|follower-tail|mqtt-tail)
        # Placement: the loadgen sits on the box that is neither the shard leader nor the
        # target follower, on both engines. A fixed-rate publisher runs beside the reader for
        # exactly the reader's window.
        lead="" tgt="" fb=$lgbrokers
        if [ "$TOPO" = single ]; then
          lead=${brokers[0]} tgt=$lead
        else
          lead=$(on "$CP_BOX" repl "$dir" | sed -n 's/.*leaders=broker-\([0-9]*\):.*/\1/p')
          [ -n "$lead" ] || status=no-leader
          [ "${#brokers[@]}" -ge 3 ] || status=needs-3-boxes
          if [ "$status" = ok ]; then
            if [ "$KIND" = mqtt-tail ]; then
              # MQTT subscribers must be on the leader; the generator is on a box that is not.
              tgt=$lead
              for b in "${brokers[@]}"; do [ "$b" != "$lead" ] && { lg=$b; break; }; done
            else
              for b in "${brokers[@]}"; do [ "$b" != "$lead" ] && { tgt=$b; break; }; done
              for b in "${brokers[@]}"; do [ "$b" != "$lead" ] && [ "$b" != "$tgt" ] && { lg=$b; break; }; done
            fi
            [ "$lg" = "$CP_BOX" ] || raw "$CP_BOX" "cat $dir/tokens/client.jwt" | on "$lg" put "$dir/tokens/client.jwt"
          fi
        fi
        stamp="" tail_rate=$KAFKA_TAIL_RATE
        if [ "$KIND" = mqtt-tail ]; then
          tail_rate=$MQTT_TAIL_RATE
          args="--scenario mqtt-subscribe --fanout $TAIL_SUBS --duration-secs $TAIL_SECS --mqtt-addrs ${IP[$tgt]}:11883 --mqtt-topic-prefix bench/"
        elif [ "$KIND" = follower-tail ]; then
          fb="${IP[$tgt]}:15000"
          args="--scenario subscribe --direct --fanout $TAIL_SUBS --concurrency $TAIL_SUBS --duration-secs $TAIL_SECS --stamp-send-time"
          stamp=--stamp-send-time
        else
          args="--scenario resume --concurrency $RESUME_WORKERS --resume-span $RESUME_SPAN --resume-history $RESUME_HISTORY --duration-secs $TAIL_SECS"
        fi
        fg_common="--brokers $fb --environment $PARITY_ENV-$side --stream $STREAM_NAME"
        if [ "$KIND" = mqtt-tail ]; then
          # A QoS 1 window of 4 holds 4 connections to ~3200 msg/s at a 5 ms ack, so the paced
          # publisher fell behind its rate and kept sending past the window (#3689).
          bg_args="--scenario mqtt-publish --payload-bytes $PAYLOAD --concurrency $TAIL_PUBLISHERS --in-flight $MQTT_WINDOW --rate $tail_rate --duration-secs $TAIL_SECS --mqtt-addrs $mqtt_addrs --mqtt-topic-prefix bench/"
        else
          bg_args="--scenario ingest --payload-bytes $PAYLOAD --batch $BATCH --concurrency $TAIL_PUBLISHERS --in-flight $TAIL_IN_FLIGHT --rate $tail_rate --duration-secs $TAIL_SECS --keys 8 --shards 1 --cluster $stamp"
        fi
        limit=$((TAIL_SECS + 240)) ;;
      kafka-tail)
        limit=$((TAIL_SECS + 600)) ;;
      failover)
        # The leader's box is the one to kill; the generator runs on another so it survives.
        lead=$(on "$CP_BOX" repl "$dir" | sed -n 's/.*leaders=broker-\([0-9]*\):.*/\1/p')
        [ -n "$lead" ] || status=no-leader
        for b in "${BOXES[@]}"; do [ "$b" != "$lead" ] && lg=$b && break; done
        [ "$lg" = "$CP_BOX" ] || raw "$CP_BOX" "cat $dir/tokens/client.jwt" | on "$lg" put "$dir/tokens/client.jwt"
        args="--scenario failover --payload-bytes 256 --duration-secs $FAIL_SECS"
        limit=$((FAIL_SECS + 240)) ;;
    esac
  fi
  if [ "$status" = ok ]; then
    if [ "$KIND" = kafka ]; then
      on "$lg" kafka-install > "$loc/kafka-install.txt" 2>&1 || true
      cpu_before
      on "$lg" kafka "$dir" 1800 "$kafka_boot" "default.$STREAM_NAME" "$KAFKA_RECORDS" "$PAYLOAD" > "$loc/loadgen.txt" 2>&1 \
        || status=loadgen-failed
      cpu_after
    elif [ "$KIND" = kafka-tail ]; then
      on "$lg" kafka-install > "$loc/kafka-install.txt" 2>&1 || true
      cpu_before
      on "$lg" kafka-tail "$dir" "$limit" "$kafka_boot" "default.$STREAM_NAME" "$((KAFKA_TAIL_RATE * TAIL_SECS))" "$PAYLOAD" "$KAFKA_TAIL_RATE" > "$loc/loadgen.txt" 2>&1 \
        || status=loadgen-failed
      cpu_after
    elif [ "$KIND" = resume ] || [ "$KIND" = follower-tail ] || [ "$KIND" = mqtt-tail ]; then
      if [ "$KIND" = resume ]; then
        # The history the resumes draw from is written first and is the same size on both
        # engines, so the offsets do not depend on how fast the publisher ran.
        on "$lg" loadgen "$dir" 600 $common --scenario ingest --payload-bytes $PAYLOAD --batch $BATCH \
          --concurrency 1 --in-flight 1 --total $RESUME_HISTORY --keys 8 --shards 1 --cluster \
          > "$loc/prefill.txt" 2>&1 || status=prefill-failed
      fi
      if [ "$status" = ok ]; then
        start=$(raw "$lg" "date +%s.%N"); start=$(python3 -c "print(float('$start') + 15)")
        cpu_before "$start"
        on "$lg" loadgen-bg "$dir" ingest $((TAIL_SECS + 240)) $common $bg_args --start-at "$start" > "$loc/ingest-start.txt" 2>&1 || status=loadgen-failed
        on "$lg" loadgen "$dir" "$limit" $fg_common $args --start-at "$start" > "$loc/loadgen.txt" 2>&1 || status=loadgen-failed
        cpu_after
        # The publisher ends with the window. Wait for it, so its rate is read and not
        # guessed at and nothing carries into the next cell.
        on "$lg" wait-json "$dir" ingest 90 > "$loc/ingest-wait.txt" 2>&1 || status=publisher-failed
        raw "$lg" "cat $dir/ingest.log" > "$loc/ingest.txt" 2>&1 || status=publisher-failed
      fi
    elif [ "$KIND" = failover ]; then
      start=$(raw "$lg" "date +%s.%N"); start=$(python3 -c "print(float('$start') + 15)")
      on "$lg" loadgen "$dir" "$limit" $common $args --start-at "$start" --kill-file "$dir/kill.at" > "$loc/loadgen.txt" 2>&1 &
      LGPID=$!
      sleep 30   # 15 s to the start, 15 s into the run
      # The kill instant comes from the killed box right before the signal; the loadgen
      # measures from it, so a stall earlier in the run is not counted.
      kt=$(on "$lead" kill-broker "$dir") || status=kill-failed
      killed=$lead
      echo "$kt" | on "$lg" put "$dir/kill.at"
      wait "$LGPID" || status=loadgen-failed
      LGPID=""
    else
      cpu_before
      on "$lg" loadgen "$dir" "$limit" $common $args > "$loc/loadgen.txt" 2>&1 || status=loadgen-failed
      cpu_after
    fi
    grep -m1 '^LOADGEN_JSON ' "$loc/loadgen.txt" | sed 's/^LOADGEN_JSON //' > "$loc/loadgen.json" || true
    [ -s "$loc/loadgen.json" ] || { [ "$status" != ok ] || status=loadgen-failed; }
    # The idle cell carries its formation time into the JSON the summary reads.
    if [ "$status" = ok ] && [ "$IDLE" -gt 0 ]; then
      python3 - "$loc/loadgen.json" "$loc/idle.txt" <<'PY' || status=idle-record-failed
import json, re, sys
d = json.load(open(sys.argv[1]))
m = re.search(r"idle_groups=(\d+) .* form_secs=(\d+)", open(sys.argv[2]).read())
d.update({"idle_groups": int(m.group(1)), "idle_form_s": int(m.group(2))})
json.dump(d, open(sys.argv[1], "w"))
PY
    fi
    # The background publisher is part of the measurement: it must have finished, sent
    # nothing that failed, and held 95% of the target rate. Otherwise the two engines were
    # not read under the same load and the cell is invalid, not a pass.
    if [ "$status" = ok ] && { [ "$KIND" = resume ] || [ "$KIND" = follower-tail ] || [ "$KIND" = mqtt-tail ]; }; then
      python3 - "$loc/loadgen.json" "$loc/ingest.txt" "$tail_rate" "$lead" "$tgt" "$lg" <<'PY' || status=publisher-invalid
import json, sys
path, ingest, target, lead, tgt, lg = sys.argv[1:7]
d = json.load(open(path))
lines = [l for l in open(ingest) if l.startswith("LOADGEN_JSON ")]
if not lines:
    sys.exit("publisher left no LOADGEN_JSON")
p = json.loads(lines[0].split(" ", 1)[1])
rate, target = p.get("throughput_msg_s"), float(target)
if p.get("failed_sends"):
    sys.exit("publisher failed %s sends" % p["failed_sends"])
if rate is None or rate < 0.95 * target:
    sys.exit("publisher held %s of %s msg/s" % (rate, target))
d.update({"publish_throughput_msg_s": rate, "publish_target_msg_s": target,
          "publish_failed_sends": p.get("failed_sends", 0),
          "placement": {"leader_box": lead, "target_box": tgt, "loadgen_box": lg}})
json.dump(d, open(path, "w"))
PY
    fi
    if [ "$status" = ok ] && [ "$KIND" = kafka-tail ]; then
      python3 - "$loc/loadgen.json" <<'PY' || status=kafka-tail-invalid
import json, sys
d = json.load(open(sys.argv[1]))
if d["consumed_records"] < d["produced_records"]:
    sys.exit("consumed %s of %s records" % (d["consumed_records"], d["produced_records"]))
if d["publish_throughput_msg_s"] < 0.95 * d["publish_target_msg_s"]:
    sys.exit("producer held %s of %s msg/s" % (d["publish_throughput_msg_s"], d["publish_target_msg_s"]))
PY
    fi
    if [ "$KIND" = failover ] && [ -s "$loc/loadgen.json" ]; then
      python3 -c '
import json, sys
d = json.load(open(sys.argv[1])); dur = float(sys.argv[2])
sys.exit(0 if 3 < d["kill_at_s"] < dur - 5 else 1)' "$loc/loadgen.json" "$FAIL_SECS" || status=kill-missed
    fi
    for b in "${brokers[@]}"; do
      [ "$b" = "$killed" ] && continue
      e=$(on "$b" engine "$dir"); echo "box$b after $e" >> "$loc/engine.txt"
      want=$side; [ "$side" != baseline ] || want=""
      case "$e" in *"env=$want "*"alive=1") ;; *) status=engine-mismatch-after ;; esac
    done
  fi
  for b in "${BOXES[@]}"; do on "$b" logs "$dir" > "$loc/logs-box$b.txt" 2>&1 || true; done
  for b in "${BOXES[@]}"; do on "$b" stop "$dir" || true; done
  for b in "${BOXES[@]}"; do on "$b" wipe "$dir" || true; done
  CUR=""
  # A cell that did not measure leaves no JSON for the summary to read.
  [ "$status" = ok ] || rm -f "$loc/loadgen.json"
  printf '%s\t%s\t%s\t%s\t%s\n' "$r" "$cell" "$side" "$lg" "$status" >> "$OUT/cells.tsv"
  log "   $name: $status"
}

# --- rounds ----------------------------------------------------------------------
printf 'round\tcell\tside\tloadgen_box\tstatus\n' > "$OUT/cells.tsv"
for r in $(seq 1 "$ROUNDS"); do
  # Rotate the starting side each round: with two sides that is hybrid-first on odd rounds.
  n=${#SIDE_LIST[@]}; sides=""
  for ((k = 0; k < n; k++)); do sides="$sides ${SIDE_LIST[$(( (r - 1 + k) % n ))]}"; done
  log "round $r: $sides"
  for cell in $CELLS; do
    for side in $sides; do run_cell "$r" "$cell" "$side"; done
  done
done

rc=0
python3 "$here/summarize.py" "$OUT" ${STRICT:+--strict} > /dev/null || rc=$?
cat "$OUT/results.md"
log "results in $OUT/results.md and results.json"
exit $rc
