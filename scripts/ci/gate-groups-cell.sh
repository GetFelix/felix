#!/usr/bin/env bash
# One groups-per-broker trial of the no-regression gate (docs/release-gate.md, cell 10): start
# three brokers with one RF 3 stream of N shards, let them settle, then read each broker's
# resident memory and CPU from /proc over an idle window. Writes one JSON object.
#
#   gate-groups-cell.sh <bin dir> <side> <shards> <settle cap secs> <window secs> <kill 0|1> <out.json> <sync ms>
#
# <bin dir> holds the side's felix-cluster, felix-broker and felix-loadgen (see gate-perf.yml).
#   ENGINE=raft   sets FELIX_SHARD_ENGINE and checks the shard directories carry the Raft marker.
#                 Without it the side must carry none (the v0.7 baseline).
#   <sync ms>     the brokers' FELIX_CONTROLPLANE_SYNC_INTERVAL_MS. It is set over the harness's own
#                 value and then read back from each broker's environment.
#   REF=<name>    only printed in the measured-condition line.
#   kill=1        after the idle window, drive ingest and SIGKILL one broker ten seconds in. The
#                 survivors' resident memory is sampled every two seconds until the load ends.
#   The settle runs until per-broker CPU stops falling, capped at <settle cap secs>.
#   UP_LOG_DIR=<dir>  keeps the cluster's up.log there, gzipped, win or lose.
set -euo pipefail

bin=${1:?bin dir}; side=${2:?side}; shards=${3:?shards}; settle=${4:?settle secs}
window=${5:?window secs}; kill_one=${6:?kill 0|1}; out=${7:?out file}; sync_ms=${8:?sync interval ms}
[[ "$shards" =~ ^[1-9][0-9]{0,5}$ && "$settle" =~ ^[0-9]{1,4}$ && "$window" =~ ^[1-9][0-9]{0,3}$ && "$sync_ms" =~ ^[1-9][0-9]{0,5}$ ]] \
  || { echo "shards, settle, window and sync ms must be numbers" >&2; exit 2; }
engine=${ENGINE:-}
case "$engine" in ''|raft) ;; *) echo "ENGINE must be raft or empty" >&2; exit 2 ;; esac
[ -z "$engine" ] || export FELIX_SHARD_ENGINE=$engine
# `up` sets its own short interval on each broker; `env`, last in the wrapper, overrides it.
export FELIX_BROKER_WRAPPER="${FELIX_BROKER_WRAPPER:+$FELIX_BROKER_WRAPPER }env FELIX_CONTROLPLANE_SYNC_INTERVAL_MS=$sync_ms"

work=$(mktemp -d)
export TMPDIR=$work
export FELIX_DURABLE_PREALLOCATE=false
cluster_pid=
cleanup() {
  if [ -n "${UP_LOG_DIR:-}" ] && [ -f "$work/up.log" ]; then
    mkdir -p "$UP_LOG_DIR" && gzip -c "$work/up.log" > "$UP_LOG_DIR/$side-$shards-sync$sync_ms.up.log.gz" || true
  fi
  if [ -n "$cluster_pid" ]; then
    # The brokers are the cluster's children and a SIGTERM during start-up skips its teardown, so
    # the whole process group goes: first politely, after 60 s by force.
    kill -TERM -- "-$cluster_pid" 2>/dev/null || kill "$cluster_pid" 2>/dev/null || true
    for _ in $(seq 1 60); do
      pgrep -g "$cluster_pid" >/dev/null 2>&1 || break
      sleep 1
    done
    kill -KILL -- "-$cluster_pid" 2>/dev/null || true
    wait "$cluster_pid" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT

# A broker left over from an earlier trial would add its memory and CPU to this one.
if pgrep -x felix-broker >/dev/null; then
  echo "felix-broker processes are already running: $(pgrep -x felix-broker | tr '\n' ' ')" >&2
  exit 1
fi

# Both sides count shards the same way (`up --census`, one inspect call per broker per shard):
# available means some broker takes writes for the shard, placed means the broker its assignment
# names does. Raft elects first and then hands over to the placed broker, so the two differ there.
census_secs=${CENSUS_SECS:-600}
# Its own process group, so cleanup can reach brokers a half-started cluster leaves behind.
starter=()
command -v setsid >/dev/null && starter=(setsid)
${starter[@]+"${starter[@]}"} "$bin/felix-cluster" up --nodes 3 --stream groups --shards "$shards" --replication-factor 3 --census "$census_secs" >"$work/up.log" 2>&1 &
cluster_pid=$!
started=$SECONDS
# `up` returns once every group has the leader placement names, within the harness's budgets
# (FELIX_TEST_TIMEOUT_SCALE). Failing to get there is a result with its time, not a skipped trial.
up_failed() {
  local reason
  reason=$(sed 's/\x1b\[[0-9;]*m//g' "$work/up.log" | grep -m1 '^Error:' | cut -c1-300 || true)
  tail -20 "$work/up.log" | cut -c1-300
  jq -cn --arg side "$side" --argjson shards "$shards" --argjson secs "$((SECONDS - started))" --arg why "${reason:-$1}" --argjson sync "$sync_ms" \
    '{side: $side, sync_ms: $sync, shards: $shards, replication_factor: 3, nodes: 3, failed: "up", up_secs: $secs, reason: $why}' > "$out"
  echo "$side did not get every group a leader at $shards shards after $((SECONDS - started)) s: ${reason:-$1}" >&2
  exit 1
}
for _ in $(seq 1 "${UP_WAIT_SECS:-2400}"); do
  grep -q '^cluster up\.' "$work/up.log" && break
  kill -0 "$cluster_pid" 2>/dev/null || up_failed "cluster exited"
  sleep 1
done
grep -q '^cluster up\.' "$work/up.log" || up_failed "cluster did not come up"
up_secs=$((SECONDS - started))

# Availability and balance, from the census lines, the same way on both sides.
field() { sed -E "s/.*[ ]$1=([0-9]+).*/\1/" <<<"$2"; }
for _ in $(seq 1 $((census_secs + 900))); do
  grep -q '^census done' "$work/up.log" && break
  kill -0 "$cluster_pid" 2>/dev/null || up_failed "cluster exited during the census"
  sleep 1
done
grep -q '^census done' "$work/up.log" || up_failed "the census did not finish"
lines=$(grep '^census elapsed=' "$work/up.log" || true)
[ -n "$lines" ] || up_failed "the census printed nothing"
last=$(tail -1 <<<"$lines")
t=$(field total "$last"); l=$(field serving "$last"); pl=$(field placed "$last")
sweep_ms_max=$(while read -r line; do field sweep_ms "$line"; done <<<"$lines" | sort -n | tail -1)
# A census that saw fewer groups than were created proves nothing.
[ "$t" -ge "$shards" ] || up_failed "census saw $t of $shards groups"
first_of() {
  awk -v key="$1" '{ e = ""; t = ""; v = ""
    for (i = 1; i <= NF; i++) { split($i, kv, "="); if (kv[1] == "elapsed") e = kv[2]; if (kv[1] == "total") t = kv[2]; if (kv[1] == key) v = kv[2] }
    if (t != "" && v == t) { print e; exit } }' <<<"$lines"
}
first_serving=$(first_of serving); first_placed=$(first_of placed)
census_last=$(jq -cn --argjson t "$t" --argjson l "$l" --argjson p "$pl" --argjson ms "${sweep_ms_max:-0}" \
  '{total: $t, serving: $l, placed: $p, sweep_ms_max: $ms}')
echo "census: total=$t serving=$l placed=$pl at the end; every group served after ${first_serving:-never} s, led as placed after ${first_placed:-never} s; slowest sweep ${sweep_ms_max} ms"
[ -n "$first_serving" ] || up_failed "$l of $t groups were served after $(field elapsed "$last") s ($pl led as placed)"
avail_secs=$first_serving; balanced_secs=${first_placed:-null}

pids=($(pgrep -P "$cluster_pid" -x felix-broker | sort -n))
[ "${#pids[@]}" -eq 3 ] || { echo "expected 3 felix-broker children, found ${#pids[@]}" >&2; exit 1; }

markers=$(find "$work" -type f -name engine -exec grep -lx raft {} + 2>/dev/null | wc -l | tr -d ' ')
echo "measured condition: side=$side ref=${REF:-unset} engine=${engine:-release default} FELIX_SHARD_ENGINE=${FELIX_SHARD_ENGINE:-unset} cluster=true shards=$shards rf=3 nodes=3 brokers=${pids[*]} up_secs=$up_secs raft_markers=$markers sync_ms=$sync_ms"
environs=()
for p in "${pids[@]}"; do environs+=("/proc/$p/environ"); done
"$(dirname "$0")/gate-check-sync-interval.sh" "$sync_ms" "${environs[@]}"
case "${engine:-default}" in
  raft) [ "$markers" -ge $((shards * 3)) ] || { echo "asked for raft: $markers markers is under 3 x $shards members" >&2; exit 1; } ;;
  *) [ "$markers" -eq 0 ] || { echo "baseline carries $markers raft markers" >&2; exit 1; } ;;
esac

rss_kb() {
  local v
  v=$(awk '/^VmRSS:/ {print $2}' "/proc/$1/status" 2>/dev/null)
  [ -n "$v" ] || { echo "broker $1 has no resident-memory reading" >&2; return 1; }
  echo "$v"
}
# utime + stime in clock ticks; fields 12 and 13 after the ") " that closes the command name.
ticks() { sed 's/.*) //' "/proc/$1/stat" | awk '{print $12 + $13}'; }
hz=$(getconf CLK_TCK)

# CPU of every broker over `$1` seconds, percent of one core, into the array `cpu`.
sample_cpu() {
  local before=() i
  for p in "${pids[@]}"; do before+=("$(ticks "$p")"); done
  sleep "$1"
  cpu=()
  for i in 0 1 2; do
    cpu+=("$(awk -v a="${before[$i]}" -v b="$(ticks "${pids[$i]}")" -v hz="$hz" -v w="$1" 'BEGIN {printf "%.3f", (b - a) / hz / w * 100}')")
  done
}
# Settled when two 30 s windows in a row agree within 10% (or both sit under 0.5% of a core),
# for the busiest broker. Capped at `settle` seconds, and `settled` says whether it was reached.
settle_started=$SECONDS
settled=false
prev=
while [ $((SECONDS - settle_started)) -lt "$settle" ]; do
  sample_cpu 30
  now=$(printf '%s\n' "${cpu[@]}" | sort -g | tail -1)
  echo "settling $side shards=$shards sync_ms=$sync_ms: busiest broker ${now}% of a core after $((SECONDS - settle_started)) s"
  if [ -n "$prev" ] && awk -v a="$prev" -v b="$now" 'BEGIN {d = a - b; if (d < 0) d = -d; exit !((a < 0.5 && b < 0.5) || d <= 0.1 * a)}'; then
    settled=true; break
  fi
  prev=$now
done
settle_secs=$((SECONDS - settle_started))
rss0=()
for p in "${pids[@]}"; do rss0+=("$(rss_kb "$p")"); done
sample_cpu "$window"
rss1=()
for p in "${pids[@]}"; do rss1+=("$(rss_kb "$p")"); done
for v in "${rss0[@]}" "${rss1[@]}"; do
  [ -n "$v" ] || { echo "a broker gave no resident-memory reading" >&2; exit 1; }
done
echo "idle $side shards=$shards sync_ms=$sync_ms: rss_kb start=${rss0[*]} end=${rss1[*]} cpu_percent=${cpu[*]}"

killed=null
if [ "$kill_one" = 1 ]; then
  session=$work/felix-cluster.json
  brokers=$(jq -r '[.nodes[].client_addr] | join(",")' "$session")
  victim=${pids[0]}
  "$bin/felix-loadgen" --brokers "$brokers" \
    --tenant "$(jq -r .tenant_id "$session")" --namespace "$(jq -r .namespace "$session")" \
    --token "$(jq -r .client_token "$session")" \
    --stream groups --payload-bytes 1024 --batch 1 --scenario ingest --in-flight 8 --concurrency 4 \
    --duration-secs 40 --environment "gate-groups-$side" >"$work/loadgen.out" 2>"$work/loadgen.err" &
  load_pid=$!
  peak=("0" "0" "0")
  for tick in $(seq 1 22); do
    sleep 2
    [ "$tick" -ne 5 ] || { kill -9 "$victim"; echo "killed broker $victim under load"; }
    for i in 1 2; do
      v=$(rss_kb "${pids[$i]}" 2>/dev/null || echo 0)
      [ "$v" -le "${peak[$i]}" ] || peak[$i]=$v
    done
  done
  # The load generator may fail sends to the dead broker; the point is the survivors' memory.
  wait "$load_pid" || echo "loadgen exited non-zero (expected with a broker down)"
  alive=0
  for i in 1 2; do kill -0 "${pids[$i]}" 2>/dev/null && alive=$((alive + 1)); done
  [ "$alive" -eq 2 ] || { echo "a surviving broker died under the load" >&2; exit 1; }
  tail -3 "$work/loadgen.out" | cut -c1-300 || true
  killed=$(jq -cn --argjson a "${peak[1]}" --argjson b "${peak[2]}" '{survivor_peak_rss_kb: [$a, $b]}')
fi

jq -cn --arg side "$side" --arg engine "${engine:-default}" --argjson shards "$shards" \
  --argjson up "$up_secs" --argjson avail "$avail_secs" --argjson balanced "$balanced_secs" --argjson census "$census_last" --argjson settle "$settle_secs" --argjson settled "$settled" --argjson window "$window" \
  --argjson r0 "$(printf '%s\n' "${rss0[@]}" | jq -cs .)" \
  --argjson r1 "$(printf '%s\n' "${rss1[@]}" | jq -cs .)" \
  --argjson cpu "$(printf '%s\n' "${cpu[@]}" | jq -cs .)" \
  --argjson killed "$killed" --argjson sync "$sync_ms" \
  '{side: $side, engine: $engine, sync_ms: $sync, shards: $shards, replication_factor: 3, nodes: 3, up_secs: $up, avail_secs: $avail,
    balanced_secs: $balanced, census: $census,
    settle_secs: $settle, settled: $settled, window_secs: $window, rss_kb_start: $r0, rss_kb: $r1,
    cpu_percent: $cpu, killed: $killed}' > "$out"
