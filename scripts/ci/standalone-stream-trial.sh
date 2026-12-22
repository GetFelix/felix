#!/usr/bin/env bash
# One ingest trial against a standalone broker without durable storage: a control
# plane in memory, one broker with no node id and no storage directory, an
# in-memory stream, and felix-loadgen's ingest scenario. Writes the loadgen's
# LOADGEN_JSON object to <out>.
#
#   standalone-stream-trial.sh <bin dir> <label> <payload bytes> <batch> <secs> <out.json>
#
# <bin dir> holds felix-controlplane, felix-broker and felix-loadgen. The trial
# fails unless the stream was created in memory and the broker's log shows how it
# served it. With ENGINE=raft the stream must have opened as a memory group and
# have served nothing else. Without it (a release before memory groups) no shard
# may have: that side runs its own in-memory path.
#
# Optional environment:
#   ENGINE=raft            as in gate-perf-cell.sh
#   IN_FLIGHT=N            one publisher with N batches outstanding (default 4 publishers x 8)
#   BROKER_ENV="K=V ..."   exported for the broker only, as in gate-perf-cell.sh
#   CLUSTER=on|off         as in gate-perf-cell.sh, default on: each side publishes through its
#                          loadgen's cluster client (--cluster), or with off through plain
#                          connections, one per publisher. The two sides' loadgens default to
#                          different modes, so the mode is always named, and the trial fails
#                          unless the loadgen reports the one asked for.
#   LOG_DIR=<dir>          keeps the broker's and the control plane's logs, gzipped
#   CAPTURE_DIR=<dir>      opt-in profile: a 6 s `perf record` of the broker and of the loadgen mid-trial (frame-pointer
#                          call graphs, so build with -C force-frame-pointers=yes), its flat and
#                          inclusive reports, folded stacks, and a /metrics scrape at the end, in
#                          <dir>/<label>/. Off when unset, so normal runs change nothing.
set -euo pipefail

bin=${1:?bin dir}; label=${2:?label}; payload=${3:?payload bytes}; batch=${4:?batch}
secs=${5:?seconds}; out=${6:?output file}
for n in "$payload" "$batch" "$secs"; do
  [[ "$n" =~ ^[0-9]{1,9}$ ]] || { echo "payload, batch and seconds must be numbers" >&2; exit 2; }
done
publishers=${PUBLISHERS:-16} in_flight=64
if [ -n "${IN_FLIGHT:-}" ]; then
  [[ "$IN_FLIGHT" =~ ^[1-9][0-9]{0,2}$ ]] || { echo "IN_FLIGHT must be a number" >&2; exit 2; }
  publishers=1 in_flight=$IN_FLIGHT
fi
engine=${ENGINE:-}
case "$engine" in ''|raft) ;; *) echo "ENGINE must be raft or empty" >&2; exit 2 ;; esac
[ -z "$engine" ] || export FELIX_SHARD_ENGINE=$engine
broker_env=()
read -ra broker_env <<<"${BROKER_ENV:-}"
for kv in ${broker_env[@]+"${broker_env[@]}"}; do
  [[ "$kv" =~ ^[A-Z][A-Z0-9_]*= ]] || { echo "BROKER_ENV needs KEY=VALUE with KEY matching ^[A-Z][A-Z0-9_]*\$" >&2; exit 2; }
  case "${kv%%=*}" in
    FELIX_NODE_ID|FELIX_DURABLE_STORAGE_DIR) echo "BROKER_ENV may not set ${kv%%=*}: the trial is a standalone broker without storage" >&2; exit 2 ;;
  esac
done
for b in felix-controlplane felix-broker felix-loadgen; do
  [ -x "$bin/$b" ] || { echo "no $b in $bin" >&2; exit 2; }
done
# v0.7.x's loadgen defaults to plain connections and 0.8's to the cluster client.
cluster_mode=${CLUSTER:-on}
loadgen_help=$("$bin/felix-loadgen" --help 2>&1 || true)
case "$cluster_mode" in
  on)
    grep -q -- '--cluster' <<<"$loadgen_help" \
      || { echo "::error::$label: this felix-loadgen has no --cluster" >&2; exit 2; }
    mode=(--cluster) want_cluster=true ;;
  off)
    mode=() want_cluster=false
    ! grep -q -- '--no-cluster' <<<"$loadgen_help" || mode=(--no-cluster) ;;
  *) echo "CLUSTER must be on or off" >&2; exit 2 ;;
esac

tenant=perf ns=default stream=perf boot_token=stream-trial-bootstrap-only
work=$(mktemp -d)
cp_pid='' broker_pid=''
cleanup() {
  for pid in $broker_pid $cp_pid; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  if [ -n "${LOG_DIR:-}" ]; then
    mkdir -p "$LOG_DIR"
    for f in cp broker loadgen; do
      [ ! -f "$work/$f.log" ] || gzip -c "$work/$f.log" > "$LOG_DIR/$label-$f.log.gz" || true
    done
  fi
  rm -rf "$work"
}
trap cleanup EXIT

# Ports the OS hands out now; the processes bind them a moment later.
read -r cp_port cp_metrics cp_boot broker_metrics quic_port <<<"$(python3 - <<'EOF'
import socket
held = []
for kind in [socket.SOCK_STREAM] * 4 + [socket.SOCK_DGRAM]:
    s = socket.socket(socket.AF_INET, kind)
    s.bind(("127.0.0.1", 0))
    held.append(s)
print(" ".join(str(s.getsockname()[1]) for s in held))
EOF
)"

wait_ready() { # <url> <secs> <log>
  local i
  for ((i = 0; i < $2 * 4; i++)); do
    curl -fsS -o /dev/null "$1" 2>/dev/null && return 0
    sleep 0.25
  done
  tail -30 "$3" >&2
  return 1
}

# Dev tokens need bootstrap on loopback, which is where everything here listens.
env FELIX_CONTROLPLANE_STORAGE_BACKEND=memory \
  FELIX_CONTROLPLANE_BIND="127.0.0.1:$cp_port" FELIX_CONTROLPLANE_METRICS_BIND="127.0.0.1:$cp_metrics" \
  FELIX_BOOTSTRAP_ENABLED=true FELIX_BOOTSTRAP_BIND_ADDR="127.0.0.1:$cp_boot" \
  FELIX_BOOTSTRAP_TOKEN=$boot_token FELIX_BOOTSTRAP_DEV_TOKENS=true RUST_LOG=info \
  "$bin/felix-controlplane" >"$work/cp.log" 2>&1 &
cp_pid=$!
wait_ready "http://127.0.0.1:$cp_metrics/ready" 60 "$work/cp.log" || { echo "control plane not ready" >&2; exit 1; }

cp=http://127.0.0.1:$cp_port/v1/tenants/$tenant
boot=http://127.0.0.1:$cp_boot/internal/bootstrap/tenants/$tenant
json=(-fsS -H 'Content-Type: application/json')
curl "${json[@]}" -o /dev/null -H "X-Felix-Bootstrap-Token: $boot_token" -X POST "$boot/initialize" -d @- <<EOF
{"display_name":"$tenant","idp_issuers":[],"initial_admin_principals":["p:admin"],
 "policies":[
  {"subject":"role:broker","object":"cluster:*","action":"node.view"},
  {"subject":"role:client","object":"namespace:$tenant/*","action":"ns.manage"}],
 "groupings":[{"user":"p:broker","role":"role:broker"},{"user":"p:client","role":"role:client"}]}
EOF
token() { # <request json> <out file>
  curl "${json[@]}" -H "X-Felix-Bootstrap-Token: $boot_token" -X POST "$boot/dev-token" -d "$1" | jq -er .felix_token > "$2"
}
token '{"principal":"p:broker","audience":"felix-controlplane"}' "$work/node.jwt"
token '{"principal":"p:client","audience":"felix-controlplane","requested":["ns.manage","stream.manage"]}' "$work/admin.jwt"
token '{"principal":"p:client","audience":"felix-broker","requested":["stream.publish","stream.subscribe"]}' "$work/client.jwt"
admin=(-H "Authorization: Bearer $(cat "$work/admin.jwt")")
curl "${json[@]}" -o /dev/null "${admin[@]}" -X POST "$cp/namespaces" -d "{\"namespace\":\"$ns\",\"display_name\":\"$ns\"}"
curl "${json[@]}" -o /dev/null "${admin[@]}" -X POST "$cp/namespaces/$ns/streams" -d @- <<EOF
{"tenant_id":"$tenant","namespace":"$ns","stream":"$stream","kind":"Stream","shards":48,"replication_factor":1,
 "retention":{"max_age_seconds":null,"max_size_bytes":null},"consistency":"Leader","region":null,
 "delivery":"AtLeastOnce","durable":false,"mount":null}
EOF

# No FELIX_NODE_ID: standalone. No FELIX_DURABLE_STORAGE_DIR: nothing on disk.
# Both are removed rather than trusted to be unset in the caller. One QUIC
# listener, as the cluster harness runs: unset, the count follows the cores and
# needs a run of free ports.
env -u FELIX_NODE_ID -u FELIX_DURABLE_STORAGE_DIR \
  FELIX_CONTROLPLANE_URL="http://127.0.0.1:$cp_port" FELIX_NODE_TOKEN_FILE="$work/node.jwt" \
  FELIX_QUIC_BIND="127.0.0.1:$quic_port" FELIX_QUIC_LISTENERS=1 \
  FELIX_BROKER_METRICS_BIND="127.0.0.1:$broker_metrics" ${broker_env[@]+"${broker_env[@]}"} \
  RUST_LOG=info "$bin/felix-broker" >"$work/broker.log" 2>&1 &
broker_pid=$!
wait_ready "http://127.0.0.1:$broker_metrics/ready" 60 "$work/broker.log" || { echo "broker not ready" >&2; exit 1; }

# Let the broker pick the stream up and open its shard before measuring. A release
# without memory groups logs nothing for it, so that side waits a fixed time.
for _ in $(seq 1 60); do
  grep -q 'in-memory shard serving' "$work/broker.log" 2>/dev/null && break
  sleep 0.5
done
sleep 3

cpu() { awk '{print $14+$15}' "/proc/$broker_pid/stat"; }
udp() { awk '/^Udp: [0-9]/{print $5}' /proc/net/snmp; }
cpu0=$(cpu) udp0=$(udp)
"$bin/felix-loadgen" --brokers "127.0.0.1:$quic_port" --tenant "$tenant" --namespace "$ns" \
  --token-file "$work/client.jwt" --stream "$stream" --payload-bytes "$payload" --batch "$batch" \
  --scenario ingest --keys 48 --shards 48 --in-flight "$in_flight" --concurrency "$publishers" --duration-secs "$secs" \
  --environment "$label" "${mode[@]+"${mode[@]}"}" >"$work/loadgen.log" 2>&1 &
loadgen_pid=$!
profile_pid=
if [ -n "${CAPTURE_DIR:-}" ] && command -v perf >/dev/null; then
  # Mid-trial, clear of the connect and the tail. One recording of the broker and the
  # loadgen over the same 6 s (a second `perf record` would not get its own locked
  # buffer as a normal user), split by pid below.
  (sleep $(( secs > 20 ? 10 : secs / 3 )); perf record -F 999 --call-graph fp --no-buildid --no-buildid-cache \
    -p "$broker_pid,$loadgen_pid" -o "$work/perf.data" -- sleep 6 >/dev/null 2>&1 || true) &
  profile_pid=$!
fi
loadgen_rc=0; wait "$loadgen_pid" || loadgen_rc=$?
cpu1=$(cpu) udp1=$(udp)
[ "$loadgen_rc" = 0 ] || { tail -20 "$work/loadgen.log" >&2; echo "loadgen failed" >&2; exit 1; }
[ -z "$profile_pid" ] || wait "$profile_pid" || true
if [ -n "${CAPTURE_DIR:-}" ]; then
  cap=$CAPTURE_DIR/$label
  mkdir -p "$cap"
  curl -s --max-time 2 "http://127.0.0.1:$broker_metrics/metrics" | grep '^felix_' > "$cap/metrics.txt" || true
  for proc in broker loadgen; do
    data=$work/perf.data pid=$broker_pid pre=perf
    [ "$proc" = broker ] || pid=$loadgen_pid pre=perf-$proc
    [ -s "$data" ] || continue
    # Total samples over the same window: with the trial's msg/s, samples per message.
    timeout 180 perf report -i "$data" --pid "$pid" --stdio --no-inline -g none --no-children --sort comm \
      --percent-limit 0.5 > "$cap/$pre-threads.txt" 2>/dev/null || true
    # --no-inline: resolving inlined frames walks DWARF per sample and takes minutes.
    timeout 180 perf report -i "$data" --pid "$pid" --stdio --no-inline -g none --no-children --sort sym \
      --percent-limit 0.2 > "$cap/$pre-self.txt" 2>/dev/null || true
    timeout 180 perf report -i "$data" --pid "$pid" --stdio --no-inline -g none --children --sort sym \
      --percent-limit 1 > "$cap/$pre-inclusive.txt" 2>/dev/null || true
    # comm;root;...;leaf count, flamegraph.pl input.
    timeout 240 perf script -i "$data" --pid "$pid" --no-inline 2>/dev/null | awk '
      function flush(   s, i) {
        if (have) { s = comm; for (i = n; i >= 1; i--) s = s ";" fr[i]; cnt[s]++ }
        have = 0; n = 0
      }
      /^[^ \t]/ { flush(); comm = $1; have = 1; next }
      /^[ \t]+[0-9a-f]+ / {
        line = $0
        sub(/^[ \t]+[0-9a-f]+ /, "", line); sub(/ \([^)]*\)$/, "", line)
        sub(/\+0x[0-9a-f]+$/, "", line); gsub(/;/, ":", line)
        fr[++n] = line; next
      }
      /^$/ { flush() }
      END { flush(); for (s in cnt) print s, cnt[s] }' | gzip -6 > "$cap/$pre-folded.txt.gz" || true
  done
fi

# How the broker served the stream, from its own log; a trial that cannot show it fails.
log=$(sed 's/\x1b\[[0-9;]*m//g' "$work/broker.log")
serving=$(grep 'in-memory shard serving' <<<"$log" | grep -E "stream(=|\":)\"?$stream\b" || true)
opened=$(grep -cE 'memory_group(=|":)true' <<<"$serving" || true)
on_engine=$(grep -cE 'engine(=|":)"raft"' <<<"$serving" || true)
echo "memory check: $label: standalone broker, no node id, no storage dir; stream $stream durable: false, $opened shard open(s) as memory groups, $on_engine served by the Raft engine"
case "${engine:-default}:$opened" in
  raft:0) echo "::error::$label: asked for raft but the stream was never served as a memory group" >&2
          grep -iE 'shard|stream|memory' <<<"$log" | head -10 >&2; exit 1 ;;
  raft:*|default:0) ;;
  *) echo "::error::$label: asked for the release default but $opened shards were memory groups" >&2; exit 1 ;;
esac

grep '^LOADGEN_JSON ' "$work/loadgen.log" | head -1 | cut -d' ' -f2- > "$out"
jq -e '.acked_sends > 0 and ((.acked_throughput_msg_s // .throughput_msg_s) > 0)' "$out" >/dev/null \
  || { echo "::error::$label: no ingest row from the loadgen" >&2; tail -20 "$work/loadgen.log" >&2; exit 1; }
jq -e --argjson want "$want_cluster" '.cluster == $want' "$out" >/dev/null \
  || { echo "::error::$label: asked for cluster=$want_cluster but the loadgen ran cluster=$(jq -c .cluster "$out")" >&2; exit 1; }

if [ "$engine" = raft ]; then
  grouped=false; [[ "${BROKER_ENV:-}" != *GROUP_IN_MEMORY=1* ]] || grouped=true
  grep -E "experiment: grouped in-memory publishes" <<<"$log" | grep -qE "on(=|\":)$grouped" \
    || { echo "::error::$label: the broker does not report grouping $grouped" >&2; exit 1; }
fi
want=${EXPECT_ORDERED:-}
if [ -n "$want" ]; then
  grep -E "experiment: ordered publish answers" <<<"$log" | grep -qE "on(=|\":)$want" \
    || { echo "::error::$label: the broker does not report ordered answers $want" >&2; exit 1; }
fi
jq -c --argjson cpu "$((cpu1 - cpu0))" --argjson udp "$((udp1 - udp0))" --argjson hz "$(getconf CLK_TCK)" \
  '. + {broker_cpu_us_per_msg: ($cpu / $hz * 1e6 / .acked_records), datagrams_per_msg: ($udp / .acked_records)}' "$out" > "$out.tmp" && mv "$out.tmp" "$out"
