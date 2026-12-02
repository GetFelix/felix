#!/usr/bin/env bash
# Heap profile of one idle broker at N members (issue #3272). Three brokers, one RF 3 stream
# of N shards, as in gate-groups-cell.sh. The first broker the cluster starts runs under
# heaptrack; once the groups settle it is read for resident memory and then SIGKILLed, so the
# profile's "leaked" sections are exactly the heap that was live at that moment.
#
#   gate-groups-heap.sh <bin dir> <shards> <settle secs> <out dir>
#
# <bin dir> holds felix-cluster and the broker as felix-brk-real (built without mimalloc,
# so heaptrack sees the allocations, with symbols).
set -euo pipefail
bin=${1:?bin dir}; shards=${2:?shards}; settle=${3:?settle secs}; out=${4:?out dir}
mkdir -p "$out"
work=$(mktemp -d)
export TMPDIR=$work
export RUST_LOG=${RUST_LOG:-warn} FELIX_DURABLE_PREALLOCATE=false FELIX_SHARD_ENGINE=raft
export HEAP_DIR=$work/heap HEAP_REAL=$bin/felix-brk-real
mkdir -p "$HEAP_DIR"

cat >"$bin/felix-broker" <<'WRAP'
#!/usr/bin/env bash
# Only the first broker started is profiled.
if mkdir "$HEAP_DIR/claimed" 2>/dev/null; then
  exec heaptrack -o "$HEAP_DIR/broker" "$HEAP_REAL" "$@"
fi
exec "$HEAP_REAL" "$@"
WRAP
chmod +x "$bin/felix-broker"

cluster_pid=
cleanup() {
  [ -f "$work/up.log" ] && gzip -c "$work/up.log" >"$out/up.log.gz" || true
  if [ -n "$cluster_pid" ]; then
    kill -TERM -- "-$cluster_pid" 2>/dev/null || true
    sleep 5
    kill -KILL -- "-$cluster_pid" 2>/dev/null || true
  fi
}
trap cleanup EXIT

export FELIX_TEST_TIMEOUT_SCALE=${FELIX_TEST_TIMEOUT_SCALE:-120}
setsid "$bin/felix-cluster" up --nodes 3 --stream groups --shards "$shards" --replication-factor 3 --census 900 >"$work/up.log" 2>&1 &
cluster_pid=$!
for _ in $(seq 1 4800); do
  grep -q '^cluster up\.' "$work/up.log" && break
  kill -0 "$cluster_pid" 2>/dev/null || { tail -30 "$work/up.log"; echo "cluster exited" >&2; exit 1; }
  sleep 1
done
grep -q '^cluster up\.' "$work/up.log" || { tail -30 "$work/up.log"; echo "cluster did not come up" >&2; exit 1; }
for _ in $(seq 1 1800); do
  grep -q '^census done' "$work/up.log" && break
  sleep 1
done
grep '^census' "$work/up.log" | tail -2

# The brokers, by which one carries the heaptrack preload.
pids=($(pgrep -x felix-brk-real | sort -n))
[ "${#pids[@]}" -eq 3 ] || { echo "expected 3 brokers, found ${#pids[@]}" >&2; exit 1; }
profiled=
for p in "${pids[@]}"; do grep -q heaptrack "/proc/$p/maps" 2>/dev/null && profiled=$p; done
[ -n "$profiled" ] || { echo "no broker carries the heaptrack preload" >&2; exit 1; }
markers=$(find "$work" -type f -name engine -exec grep -lx raft {} + 2>/dev/null | wc -l | tr -d ' ')
echo "measured condition: shards=$shards rf=3 nodes=3 brokers=${pids[*]} profiled=$profiled raft_markers=$markers idle=true"
[ "$markers" -ge $((shards * 3)) ] || { echo "only $markers raft markers" >&2; exit 1; }

# Idle: wait out the settle, then read resident memory.
sleep "$settle"
rss=
for p in "${pids[@]}"; do
  v=$(awk '/^VmRSS:/ {print $2}' "/proc/$p/status")
  tag=; if [ "$p" = "$profiled" ]; then tag=" (profiled)"; fi
  rss+="broker $p$tag rss_kb=$v"$'\n'
done
printf '%s' "$rss" | tee "$out/rss.txt"

kill -KILL "$profiled"
# heaptrack symbolizes while the broker runs and finishes the file after the broker is gone.
# Wait until the zstd stream is whole and has stopped growing.
raw=
last=-1
for _ in $(seq 1 900); do
  sleep 4
  raw=$(find "$HEAP_DIR" -maxdepth 1 -name 'broker.*' \( -name '*.zst' -o -name '*.gz' \) | head -1)
  [ -n "$raw" ] || continue
  size=$(stat -c %s "$raw")
  if [ "$size" = "$last" ] && ! pgrep -f 'heaptrack' >/dev/null && zstd -tq "$raw" 2>/dev/null; then break; fi
  last=$size
done
[ -n "$raw" ] || { ls -l "$HEAP_DIR"; echo "no heaptrack output" >&2; exit 1; }
zstd -tq "$raw" || { echo "heaptrack output is not a whole stream" >&2; exit 1; }
cp "$raw" "$out/"
# -n: entries per section; -s: stack depth shown; leaked = live at the kill.
heaptrack_print -f "$raw" --print-leaks -n 40 -a 0 -T 0 -s 12 >"$out/heaptrack.txt" 2>"$out/heaptrack.err" || true
# The same leaked list, one line per allocation site (the top frame), for quick reading.
heaptrack_print -f "$raw" --print-leaks -n 60 -a 0 -T 0 -s 1 >"$out/heaptrack-flat.txt" 2>/dev/null || true
heaptrack_print -f "$raw" -n 30 -s 10 >"$out/heaptrack-default.txt" 2>/dev/null || true
heaptrack_print -f "$raw" -F "$out/leaked.folded" --flamegraph-cost-type leaked >/dev/null 2>&1 || true
ls -l "$out"
