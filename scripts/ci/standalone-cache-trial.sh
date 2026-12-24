#!/usr/bin/env bash
# One cache trial against a standalone broker without durable storage: a control
# plane in memory, one broker with no node id and no storage directory, and
# felix-loadgen's cache scenario (puts, then gets of the same keys). Writes the
# loadgen's LOADGEN_JSON object to <out>.
#
#   standalone-cache-trial.sh <bin dir> <label> <payload bytes> <out.json>
#
# <bin dir> holds felix-controlplane, felix-broker and felix-loadgen. The trial
# fails unless the broker logged that its caches have no storage behind them,
# and, when it serves them as memory groups, that the measured cache opened one.
#
# Optional environment:
#   CACHE_WARMUP=N         discarded operations of each kind (default 5000)
#   CACHE_TOTAL=N          measured operations of each kind (default 100000)
#   CACHE_CONCURRENCY=N    loadgen workers, one connection each (default 8)
#   BROKER_ENV="K=V ..."   exported for the broker only, as in gate-perf-cell.sh
#   LOG_DIR=<dir>          keeps the broker's and the control plane's logs, gzipped
set -euo pipefail

bin=${1:?bin dir}; label=${2:?label}; payload=${3:?payload bytes}; out=${4:?output file}
warmup=${CACHE_WARMUP:-5000}; total=${CACHE_TOTAL:-100000}; workers=${CACHE_CONCURRENCY:-8}
for n in "$payload" "$warmup" "$total" "$workers"; do
  [[ "$n" =~ ^[0-9]{1,9}$ ]] || { echo "payload, CACHE_WARMUP, CACHE_TOTAL and CACHE_CONCURRENCY must be numbers" >&2; exit 2; }
done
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

tenant=perf ns=default cache=perf boot_token=cache-trial-bootstrap-only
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
token '{"principal":"p:client","audience":"felix-controlplane","requested":["ns.manage","cache.manage"]}' "$work/admin.jwt"
# A broker refuses a token carrying actions it does not know: the cache actions only.
token '{"principal":"p:client","audience":"felix-broker","requested":["cache.read","cache.write"]}' "$work/client.jwt"
admin=(-H "Authorization: Bearer $(cat "$work/admin.jwt")")
curl "${json[@]}" -o /dev/null "${admin[@]}" -X POST "$cp/namespaces" -d "{\"namespace\":\"$ns\",\"display_name\":\"$ns\"}"
curl "${json[@]}" -o /dev/null "${admin[@]}" -X POST "$cp/namespaces/$ns/caches" -d "{\"cache\":\"$cache\",\"display_name\":\"$cache\",\"consistency\":\"Leader\"}"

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

"$bin/felix-loadgen" --brokers "127.0.0.1:$quic_port" --tenant "$tenant" --namespace "$ns" \
  --token-file "$work/client.jwt" --scenario cache --cache "$cache" --payload-bytes "$payload" \
  --warmup "$warmup" --total "$total" --concurrency "$workers" --environment "$label" \
  >"$work/loadgen.log" 2>&1 || { tail -20 "$work/loadgen.log" >&2; echo "loadgen failed" >&2; exit 1; }

# What served the cache, from the broker's own log. A broker with storage, or one
# that served the cache some third way, fails the trial instead of reporting.
log=$(sed 's/\x1b\[[0-9;]*m//g' "$work/broker.log")
groups=$(grep -cF 'caches run as memory groups' <<<"$log" || true)
plain=$(grep -cF 'cache is in memory and is lost on restart' <<<"$log" || true)
opened=$(grep 'in-memory shard serving' <<<"$log" | grep -E "stream(=|\":\")\"?$cache\b" | grep -cE 'memory_group(=|":)true' || true)
case "$groups:$plain" in
  1:0) store="memory groups"
       [ "$opened" -ge 1 ] || { echo "::error::$label: the broker runs caches as memory groups but never opened one for $cache" >&2; exit 1; } ;;
  0:1) store="the in-memory store" ;;
  *) echo "::error::$label: the broker did not log a storage-free cache (memory groups: $groups, in-memory store: $plain)" >&2
     grep -iE 'cache|storage' <<<"$log" | head -10 >&2; exit 1 ;;
esac
echo "cache check: $label: standalone broker, no node id, no storage dir; caches served by $store; $opened memory group(s) opened for $cache"

grep '^LOADGEN_JSON ' "$work/loadgen.log" | head -1 | cut -d' ' -f2- > "$out"
jq -e '.scenario == "cache" and .put.n > 0 and .get.n > 0' "$out" >/dev/null \
  || { echo "::error::$label: no cache row from the loadgen" >&2; tail -20 "$work/loadgen.log" >&2; exit 1; }
