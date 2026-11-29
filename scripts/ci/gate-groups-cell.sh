#!/usr/bin/env bash
# One groups-per-broker trial of the no-regression gate (docs/release-gate.md, cell 10): start
# three brokers with one RF 3 stream of N shards, let them settle, then read each broker's
# resident memory and CPU from /proc over an idle window. Writes one JSON object.
#
#   gate-groups-cell.sh <bin dir> <side> <shards> <settle secs> <window secs> <kill 0|1> <out.json>
#
# <bin dir> holds the side's felix-cluster, felix-broker and felix-loadgen (see gate-perf.yml).
#   ENGINE=raft   sets FELIX_SHARD_ENGINE and checks the shard directories carry the Raft marker.
#                 Without it the side must carry none (the v0.7 baseline).
#   kill=1        after the idle window, drive ingest and SIGKILL one broker ten seconds in. The
#                 survivors' resident memory is sampled every two seconds until the load ends.
#   UP_LOG_DIR=<dir>  keeps the cluster's up.log there, gzipped, win or lose.
set -euo pipefail

bin=${1:?bin dir}; side=${2:?side}; shards=${3:?shards}; settle=${4:?settle secs}
window=${5:?window secs}; kill_one=${6:?kill 0|1}; out=${7:?out file}
[[ "$shards" =~ ^[1-9][0-9]{0,5}$ && "$settle" =~ ^[0-9]{1,4}$ && "$window" =~ ^[1-9][0-9]{0,3}$ ]] \
  || { echo "shards, settle and window must be numbers" >&2; exit 2; }
engine=${ENGINE:-}
case "$engine" in ''|raft) ;; *) echo "ENGINE must be raft or empty" >&2; exit 2 ;; esac
[ -z "$engine" ] || export FELIX_SHARD_ENGINE=$engine

work=$(mktemp -d)
export TMPDIR=$work
export FELIX_DURABLE_PREALLOCATE=false
cluster_pid=
cleanup() {
  if [ -n "${UP_LOG_DIR:-}" ] && [ -f "$work/up.log" ]; then
    mkdir -p "$UP_LOG_DIR" && gzip -c "$work/up.log" > "$UP_LOG_DIR/$side-$shards.up.log.gz" || true
  fi
  if [ -n "$cluster_pid" ]; then
    kill "$cluster_pid" 2>/dev/null || true
    wait "$cluster_pid" 2>/dev/null || true
  fi
  rm -rf "$work"
}
trap cleanup EXIT

"$bin/felix-cluster" up --nodes 3 --stream groups --shards "$shards" --replication-factor 3 >"$work/up.log" 2>&1 &
cluster_pid=$!
started=$SECONDS
# Placement of thousands of shards takes a while; a broker that dies ends the wait early.
for _ in $(seq 1 1800); do
  grep -q '^cluster up\.' "$work/up.log" && break
  kill -0 "$cluster_pid" 2>/dev/null || { tail -40 "$work/up.log"; echo "cluster exited" >&2; exit 1; }
  sleep 1
done
grep -q '^cluster up\.' "$work/up.log" || { tail -40 "$work/up.log"; echo "cluster did not come up" >&2; exit 1; }
up_secs=$((SECONDS - started))

pids=($(pgrep -P "$cluster_pid" -x felix-broker | sort -n))
[ "${#pids[@]}" -eq 3 ] || { echo "expected 3 felix-broker children, found ${#pids[@]}" >&2; exit 1; }

markers=$(find "$work" -type f -name engine -exec grep -lx raft {} + 2>/dev/null | wc -l | tr -d ' ')
echo "measured condition: side=$side engine=${engine:-release default} shards=$shards rf=3 nodes=3 brokers=${pids[*]} up_secs=$up_secs raft_markers=$markers"
case "${engine:-default}" in
  raft) [ "$markers" -ge $((shards * 3)) ] || { echo "asked for raft: $markers markers is under 3 x $shards members" >&2; exit 1; } ;;
  *) [ "$markers" -eq 0 ] || { echo "baseline carries $markers raft markers" >&2; exit 1; } ;;
esac

rss_kb() { awk '/^VmRSS:/ {print $2}' "/proc/$1/status"; }
# utime + stime in clock ticks; fields 12 and 13 after the ") " that closes the command name.
ticks() { sed 's/.*) //' "/proc/$1/stat" | awk '{print $12 + $13}'; }
hz=$(getconf CLK_TCK)

sleep "$settle"
rss0=(); t0=()
for p in "${pids[@]}"; do rss0+=("$(rss_kb "$p")"); t0+=("$(ticks "$p")"); done
sleep "$window"
rss1=(); cpu=()
for i in 0 1 2; do
  p=${pids[$i]}
  rss1+=("$(rss_kb "$p")")
  cpu+=("$(awk -v a="${t0[$i]}" -v b="$(ticks "$p")" -v hz="$hz" -v w="$window" 'BEGIN {printf "%.3f", (b - a) / hz / w * 100}')")
done
echo "idle $side shards=$shards: rss_kb start=${rss0[*]} end=${rss1[*]} cpu_percent=${cpu[*]}"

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
  --argjson up "$up_secs" --argjson settle "$settle" --argjson window "$window" \
  --argjson r0 "$(printf '%s\n' "${rss0[@]}" | jq -cs .)" \
  --argjson r1 "$(printf '%s\n' "${rss1[@]}" | jq -cs .)" \
  --argjson cpu "$(printf '%s\n' "${cpu[@]}" | jq -cs .)" \
  --argjson killed "$killed" \
  '{side: $side, engine: $engine, shards: $shards, replication_factor: 3, nodes: 3, up_secs: $up,
    settle_secs: $settle, window_secs: $window, rss_kb_start: $r0, rss_kb: $r1,
    cpu_percent: $cpu, killed: $killed}' > "$out"
