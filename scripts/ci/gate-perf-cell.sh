#!/usr/bin/env bash
# One perf trial of the no-regression gate: start a cluster with one stream (one
# broker for RF 1, three otherwise), drive it with felix-loadgen's ingest scenario, append one JSON line.
#
#   gate-perf-cell.sh <bin dir> <side> <cell> <rf> <payload bytes> <batch> <secs> <round> <results.jsonl>
#
# <rf> is a replication factor, or `mem` for an in-memory stream on three brokers. A mem
# trial checks that the stream was created with durable: false, and that a Raft side's
# brokers served it as memory groups and a baseline's did not; a trial that cannot show
# it fails instead of reporting.
#
# <rf> `cache` is a cache cell: no cluster, one standalone broker without storage, and
# felix-loadgen's cache scenario (standalone-cache-trial.sh). A cache-put-* cell reports
# the puts, a cache-get-* cell the gets; <batch> and <secs> are ignored.
#
# <rf> `standalone` is one standalone broker without storage serving an in-memory stream,
# driven by the ingest scenario (standalone-stream-trial.sh). A Raft side must have served
# the stream as a memory group and a baseline must not. CLUSTER picks the client mode on
# both sides (see standalone-stream-trial.sh); the queue and fanout inputs do not apply.
#
# A cell named <prefix>-cache-<suffix> with a numeric <rf> is a replicated cache: the
# cluster gets a one-shard durable cache `perfcache` at that factor beside the stream,
# and felix-loadgen's cache scenario puts then gets 1 KiB values through it. One trial
# writes two rows, <prefix>-cache-put-<suffix> and <prefix>-cache-get-<suffix>. A Raft
# side fails unless the cache's directories carry the Raft marker. CACHE_WARMUP,
# CACHE_TOTAL and CACHE_CONCURRENCY are as in standalone-cache-trial.sh.
#
# A queue cell (QUEUE_TOTAL set) drains a durable stream through one consumer group
# instead: <batch> is the poll batch, and the trial fails unless every record was acked
# and the group was left with nothing in flight.
#
# <bin dir> holds felix-cluster, felix-loadgen and the side's felix-broker, which
# the cluster finds next to its own executable. The gate gives each side its own
# harness and load generator (see gate-perf.yml for why).
#
# Optional environment:
#   ENGINE=raft            sets FELIX_SHARD_ENGINE for the brokers, then checks the shard
#                          directories carry the Raft engine marker. A cell that ran without
#                          it fails instead of reporting. A build before the hybrid's removal
#                          also takes ENGINE=hybrid.
#   FELIX_DURABLE_FSYNC_MODE and FELIX_DURABLE_FSYNC_INTERVAL_MS are passed through to the
#   brokers as they are.
#   UP_LOG_DIR=<dir>       keeps the cluster's up.log there, gzipped, win or lose.
#   CAPTURE_DIR=<dir>      opt-in stall capture (#3666): keeps each broker's log, a 1 s scrape of each
#                          broker's /metrics while the loadgen runs, the loadgen's output and wall-clock
#                          start, and a listing of every file left under the brokers' data dirs, in
#                          <dir>/<side>-<cell>-r<round>/. Off when unset, so normal runs upload nothing extra.
#   Without ENGINE the side must carry no raft marker, so a baseline that ran on Raft fails.
#   BROKER_ENV="K=V K2=V2" exported for the brokers only (felix-cluster and its children), not for
#                          the loadgen. Keys must match ^[A-Z][A-Z0-9_]*$ and values hold no spaces.
#                          Never evaluated: each pair goes to `env` as one argument.
#   IN_FLIGHT=N            ingest only: N acked batches outstanding in total (one publisher,
#                          --in-flight N). Unset keeps the gate's 4 publishers x 8 in flight.
#   CLUSTER=on|off         ingest only, default on: publishers send straight to each shard's
#                          leader, as real clients do. on fails the trial if this side's
#                          felix-loadgen cannot (no --cluster in its --help) or if the client
#                          still forwarded over 1% of its acked sends (fewer only warn, #3474); off uses plain
#                          connections that a non-owner forwards. The gate passes the same
#                          value to both sides. pubsub has no such flag and ignores it.
#   INGEST_RATE=N          ingest only: offer N records/s in total instead of as fast as acks
#                          allow. The row carries it as target_msg_s. Below what the disk
#                          takes, p99 reads the write path and not the disk's queue.
#   FANOUT_TOTAL=N         runs felix-loadgen's pubsub scenario instead of ingest: one
#                          publisher sends N records unacked in <batch>-record batches to
#                          FANOUT subscribers (default 4) and <secs> is ignored. msg_s is
#                          the delivered rate and p50/p99 are publish-to-delivery, so a
#                          backlog the engine drains slowly shows up in p99.
#   FANOUT_RATE=N          with FANOUT_TOTAL: publish N records/s instead of as fast as the
#                          client allows. Unpaced, the publisher runs ahead of the subscribers
#                          by however much faster the broker ingests, so p99 reads backlog.
#   QUEUE_TOTAL=N          runs felix-loadgen's queue scenario instead: enqueue N records
#                          plus a tenth as warmup (acked, batches of 64), then drain them
#                          through a new group with <batch>-record polls, acking every record.
#                          msg_s is records acked per second after the warmup and p50/p99
#                          are poll to ack: from sending a poll to the answer of the last
#                          ack of what it returned. On Raft each poll and cursor-moving ack
#                          is a Raft entry. <secs> is ignored. The consumers always follow
#                          shard leaders, so CLUSTER does not apply.
#   QUEUE_CONSUMERS=N      queue: consumers on each shard, each its own connection (default 1).
#   QUEUE_SHARDS=N         queue: the stream's shard count (default 1); records are dealt
#                          over the shards in turn.
set -euo pipefail

bin=${1:?bin dir}; side=${2:?side}; cell=${3:?cell}; rf=${4:?replication factor}
payload=${5:?payload bytes}; batch=${6:?batch}; secs=${7:?seconds}; round=${8:?round}
results=${9:?results file}

# A cache cell (<rf> cache) has no cluster: one standalone broker without storage,
# measured by standalone-cache-trial.sh. Its row is the put or the get half.
if [ "$rf" = cache ]; then
  case "$cell" in
    cache-put*) op="put" ;;
    cache-get*) op="get" ;;
    *) echo "a cache cell is named cache-put-* or cache-get-*, not $cell" >&2; exit 2 ;;
  esac
  [ -z "${ENGINE:-}" ] || export FELIX_SHARD_ENGINE=$ENGINE
  row=$(mktemp)
  trap 'rm -f "$row"' EXIT
  LOG_DIR=${UP_LOG_DIR:-} \
    "$(dirname "$0")/standalone-cache-trial.sh" "$bin" "$side-$cell-r$round" "$payload" "$row"
  jq -c --arg side "$side" --arg cell "$cell" --argjson round "$round" --arg engine "${ENGINE:-}" --arg op "$op" \
    '{side: $side, cell: $cell, round: $round, engine: $engine,
      msg_s: .[$op].throughput_op_s, p50_us: .[$op].latency_us.p50, p99_us: .[$op].latency_us.p99,
      n: .[$op].n, concurrency: .concurrency}' "$row" >>"$results"
  exit 0
fi

# A standalone cell has no cluster either: one broker without storage, an in-memory stream.
if [ "$rf" = standalone ]; then
  [ -z "${QUEUE_TOTAL:-}${FANOUT_TOTAL:-}" ] || { echo "a standalone cell runs the ingest scenario only" >&2; exit 2; }
  row=$(mktemp)
  trap 'rm -f "$row"' EXIT
  LOG_DIR=${UP_LOG_DIR:-} \
    "$(dirname "$0")/standalone-stream-trial.sh" "$bin" "$side-$cell-r$round" "$payload" "$batch" "$secs" "$row"
  jq -c --arg side "$side" --arg cell "$cell" --argjson round "$round" --arg engine "${ENGINE:-}" \
    '{side: $side, cell: $cell, round: $round, engine: $engine, cluster: .cluster,
      forwarded_sends: .forwarded_sends, acked_sends: .acked_sends,
      msg_s: (.acked_throughput_msg_s // .throughput_msg_s),
      p50_us: .batch_ack_latency_us.p50, p99_us: .batch_ack_latency_us.p99, failed_sends: .failed_sends,
      failed_send_reasons: .failed_send_reasons, first_failed_send_ms: .first_failed_send_ms}' "$row" >>"$results"
  exit 0
fi

cluster_cache=false
case "$cell" in *-cache-*) cluster_cache=true ;; esac
if [ "$cluster_cache" = true ]; then
  [[ "$rf" =~ ^[1-9]$ ]] || { echo "a replicated cache cell takes a numeric replication factor, not $rf" >&2; exit 2; }
  [ -z "${QUEUE_TOTAL:-}${FANOUT_TOTAL:-}" ] || { echo "a cache cell runs no queue or fanout" >&2; exit 2; }
  cache_warmup=${CACHE_WARMUP:-5000}; cache_total=${CACHE_TOTAL:-100000}; cache_workers=${CACHE_CONCURRENCY:-8}
  for n in "$cache_warmup" "$cache_total" "$cache_workers"; do
    [[ "$n" =~ ^[0-9]{1,9}$ ]] || { echo "CACHE_WARMUP, CACHE_TOTAL and CACHE_CONCURRENCY must be numbers" >&2; exit 2; }
  done
fi

work=$(mktemp -d)
export TMPDIR=$work
# Brokers would otherwise reserve full segments up front.
export FELIX_DURABLE_PREALLOCATE=false
cluster_pid=
# Word-splitting without globbing; every pair is checked before anything starts.
broker_env=()
read -ra broker_env <<<"${BROKER_ENV:-}"
for kv in ${broker_env[@]+"${broker_env[@]}"}; do
  [[ "$kv" =~ ^[A-Z][A-Z0-9_]*= ]] || { echo "BROKER_ENV needs KEY=VALUE with KEY matching ^[A-Z][A-Z0-9_]*\$" >&2; exit 2; }
done
in_flight=8; publishers=4
if [ -n "${IN_FLIGHT:-}" ]; then
  [[ "$IN_FLIGHT" =~ ^[1-9][0-9]{0,2}$ ]] || { echo "IN_FLIGHT must be a number" >&2; exit 2; }
  in_flight=$IN_FLIGHT; publishers=1
fi
ingest_rate=${INGEST_RATE:-}
if [ -n "$ingest_rate" ]; then
  [[ "$ingest_rate" =~ ^[1-9][0-9]{0,7}$ ]] || { echo "INGEST_RATE must be a number" >&2; exit 2; }
  [ -z "${QUEUE_TOTAL:-}${FANOUT_TOTAL:-}" ] && [ "$cluster_cache" = false ] || { echo "INGEST_RATE is for ingest only" >&2; exit 2; }
fi
queue_total=${QUEUE_TOTAL:-}
queue_consumers=${QUEUE_CONSUMERS:-1}
queue_shards=${QUEUE_SHARDS:-1}
if [ -n "$queue_total" ]; then
  [ -z "${FANOUT_TOTAL:-}" ] || { echo "QUEUE_TOTAL and FANOUT_TOTAL pick different scenarios" >&2; exit 2; }
  [[ "$queue_total" =~ ^[1-9][0-9]{0,7}$ ]] || { echo "QUEUE_TOTAL must be a number" >&2; exit 2; }
  [[ "$queue_consumers" =~ ^[1-9][0-9]{0,2}$ ]] || { echo "QUEUE_CONSUMERS must be a number" >&2; exit 2; }
  [[ "$queue_shards" =~ ^[1-9][0-9]{0,2}$ ]] || { echo "QUEUE_SHARDS must be a number" >&2; exit 2; }
  [ "$rf" != mem ] || { echo "a queue cell runs on a durable stream, not mem" >&2; exit 2; }
fi
engine=${ENGINE:-}
case "$engine" in ''|raft|hybrid) ;; *) echo "ENGINE must be raft or hybrid" >&2; exit 2 ;; esac
[ -z "$engine" ] || export FELIX_SHARD_ENGINE=$engine
cluster_mode=${CLUSTER:-on}
case "$cluster_mode" in on|off) ;; *) echo "CLUSTER must be on or off" >&2; exit 2 ;; esac
# Checked before anything starts. A loadgen from before the flag rejects it, so ask the
# binary instead of assuming; current builds list --cluster as a no-op (it is their default).
use_cluster=false
if [ -z "${FANOUT_TOTAL:-}" ] && [ -z "$queue_total" ] && [ "$cluster_cache" = false ] && [ "$cluster_mode" = on ]; then
  "$(dirname "$0")/loadgen-supports-cluster.sh" "$bin/felix-loadgen" \
    || { echo "::error::$side's felix-loadgen has no --cluster, so $cell cannot publish to shard leaders" >&2; exit 2; }
  use_cluster=true
fi
cleanup() {
  [ -z "${scraper_pid:-}" ] || { kill "$scraper_pid" 2>/dev/null || true; wait "$scraper_pid" 2>/dev/null || true; }
  # Before the cluster stops: its teardown removes the brokers' logs and data.
  capture_keep
  if [ -n "${UP_LOG_DIR:-}" ] && [ -f "$work/up.log" ]; then
    mkdir -p "$UP_LOG_DIR" && gzip -c "$work/up.log" > "$UP_LOG_DIR/$side-$cell-r$round.up.log.gz" || true
  fi
  if [ -n "$cluster_pid" ]; then
    kill "$cluster_pid" 2>/dev/null || true
    wait "$cluster_pid" 2>/dev/null || true
  fi
  rm -rf "$work"
}
# Copies what the capture needs out of $work, win or lose. A failure here never changes the exit status.
capture_keep() {
  [ -n "${CAPTURE_DIR:-}" ] && [ -d "$work" ] || return 0
  local out=$CAPTURE_DIR/$side-$cell-r$round
  mkdir -p "$out" || return 0
  [ ! -f "$work/up.log" ] || sed 's/\x1b\[[0-9;]*m//g' "$work/up.log" | gzip -c > "$out/up.log.gz" || true
  for f in loadgen.out loadgen.err; do
    [ ! -f "$work/$f" ] || gzip -c "$work/$f" > "$out/$f.gz" || true
  done
  [ ! -d "$work/capture" ] || cp "$work"/capture/* "$out"/ 2>/dev/null || true
  # Broker logs, named by the directory that holds them (one per node).
  find "$work" -type f -name broker.log 2>/dev/null | while read -r f; do
    gzip -c "$f" > "$out/broker-$(basename "$(dirname "$f")").log.gz" || true
  done
  # Size and path of every data file, so a follower that is short of the leader shows.
  find "$work" -type f \( -path '*perf*' -o -name '*.seg' \) -printf '%s %p\n' 2>/dev/null | sed "s#$work/##" | sort -k2 > "$out/data-files.txt" || true
}
trap cleanup EXIT

# RF 1 is the single-node cell: one broker, no peers.
nodes=3
[ "$rf" = 1 ] && nodes=1
stream=(--stream perf --replication-factor "$rf")
[ "$rf" = mem ] && stream=(--stream perf --replication-factor 1 --in-memory)
[ -z "$queue_total" ] || stream+=(--shards "$queue_shards")
[ "$cluster_cache" = false ] || stream+=(--cache perfcache)
env ${broker_env[@]+"${broker_env[@]}"} "$bin/felix-cluster" up --nodes "$nodes" "${stream[@]}" >"$work/up.log" 2>&1 &
cluster_pid=$!
for _ in $(seq 1 240); do
  grep -q '^cluster up\.' "$work/up.log" && break
  kill -0 "$cluster_pid" 2>/dev/null || { cat "$work/up.log"; echo "cluster exited" >&2; exit 1; }
  sleep 0.5
done
grep -q '^cluster up\.' "$work/up.log" || { cat "$work/up.log"; echo "cluster did not come up" >&2; exit 1; }

# What the brokers resolved, once per side and cell, so a mislabelled side shows in the log.
if [ "$round" = 1 ]; then
  echo "broker settings: $side $cell (FELIX_DURABLE_FSYNC_MODE=${FELIX_DURABLE_FSYNC_MODE:-unset} FELIX_DURABLE_FSYNC_INTERVAL_MS=${FELIX_DURABLE_FSYNC_INTERVAL_MS:-unset} FELIX_SHARD_ENGINE=${FELIX_SHARD_ENGINE:-unset} extra broker env: ${broker_env[*]:-none} in-flight: ${IN_FLIGHT:-default})"
  sed 's/\x1b\[[0-9;]*m//g' "$work/up.log" | grep -iE "fsync every|engine|ack level|ack_level|AckLevel|quorum" | sort -u | head -8 | sed "s/^/  [$side $cell] /" || true
fi

session=$work/felix-cluster.json
scraper_pid=
brokers=$(jq -r '[.nodes[].client_addr] | join(",")' "$session")
# Let placement and the first leases settle before measuring.
sleep 5
send_batch=$batch
if [ -n "$queue_total" ]; then
  # <batch> is the poll batch; the enqueue, which is not timed, sends 64 a batch.
  send_batch=64
  load=(--scenario queue --poll-batch "$batch" --consumers "$queue_consumers" --shards "$queue_shards"
        --warmup $((queue_total / 10)) --total "$queue_total")
  echo "loadgen mode: $side $cell round $round queue: poll batch $batch, $queue_consumers consumer(s) on each of $queue_shards shard(s), $queue_total records, consumers follow shard leaders"
elif [ "$cluster_cache" = true ]; then
  load=(--scenario cache --cache perfcache --warmup "$cache_warmup" --total "$cache_total"
        --concurrency "$cache_workers")
  echo "loadgen mode: $side $cell round $round cache: $cache_workers workers, $cache_total puts then gets on perfcache"
elif [ -n "${FANOUT_TOTAL:-}" ]; then
  load=(--scenario pubsub --fanout "${FANOUT:-4}" --warmup 2000 --total "$FANOUT_TOTAL")
  if [ -n "${FANOUT_RATE:-}" ]; then
    [[ "$FANOUT_RATE" =~ ^[1-9][0-9]{0,7}$ ]] || { echo "FANOUT_RATE must be a number" >&2; exit 2; }
    load+=(--rate "$FANOUT_RATE")
  fi
else
  load=(--scenario ingest --in-flight "$in_flight" --concurrency "$publishers" --duration-secs "$secs")
  [ "$use_cluster" = true ] && load+=(--cluster)
  [ -z "$ingest_rate" ] || load+=(--rate "$ingest_rate")
  echo "loadgen mode: $side $cell round $round cluster=$use_cluster (CLUSTER=$cluster_mode)"
fi
echo "loadgen: $side $cell round $round uses the felix-loadgen built from $(cat "$bin/loadgen.version" 2>/dev/null || echo unknown)"
if [ -n "${CAPTURE_DIR:-}" ]; then
  mkdir -p "$work/capture"
  # The metrics ports are in the table up.log prints: "broker-N <client addr> <metrics addr>".
  sed 's/\x1b\[[0-9;]*m//g' "$work/up.log" | awk '/^broker-[0-9]+ +[0-9.]+:[0-9]+ +[0-9.]+:[0-9]+/ {print $1, $3}' > "$work/capture/metrics-ports.txt"
  date +%s%3N > "$work/capture/loadgen-start-epoch-ms.txt"
  (
    while true; do
      now=$(date +%s%3N)
      while read -r node addr; do
        { echo "# t_ms=$now"; curl -s --max-time 1 "http://$addr/metrics" | grep '^felix_' || true; } >> "$work/capture/metrics-$node.txt"
      done < "$work/capture/metrics-ports.txt"
      sleep 1
    done
  ) &
  scraper_pid=$!
fi
"$bin/felix-loadgen" --brokers "$brokers" \
  --tenant "$(jq -r .tenant_id "$session")" --namespace "$(jq -r .namespace "$session")" \
  --token "$(jq -r .client_token "$session")" \
  --stream perf --payload-bytes "$payload" --batch "$send_batch" "${load[@]}" \
  --environment "gate-$side-$cell" >"$work/loadgen.out" 2>"$work/loadgen.err" \
  || { tail -20 "$work/loadgen.err"; echo "loadgen failed" >&2; exit 1; }
if [ -n "$scraper_pid" ]; then
  # One last scrape after the trial: the counters' final values and the drained state.
  sleep 2
  while read -r node addr; do
    { echo "# t_ms=$(date +%s%3N) final"; curl -s --max-time 2 "http://$addr/metrics" | grep '^felix_' || true; } >> "$work/capture/metrics-$node.txt"
  done < "$work/capture/metrics-ports.txt"
  kill "$scraper_pid" 2>/dev/null || true; wait "$scraper_pid" 2>/dev/null || true; scraper_pid=""
fi

markers=$(find "$work" -type f -name engine -exec grep -lx raft {} + 2>/dev/null | wc -l | tr -d ' ')
echo "engine check: $side $cell round $round asked for ${engine:-the release default}, $markers shard directories carry the raft marker"
if [ "$rf" = mem ]; then
  # An in-memory stream has no shard directory, so the marker cannot show the engine.
  # The broker logs can: only a Raft broker serves an in-memory shard as a memory group.
  grep -q '^stream perf: .*durable: false$' "$work/up.log" \
    || { echo "::error::$side $cell round $round: the harness did not create perf in memory" >&2; exit 1; }
  serving=$(find "$work" -type f -name broker.log -exec cat {} + 2>/dev/null | sed 's/\x1b\[[0-9;]*m//g' | grep 'in-memory shard serving' || true)
  grouped=$(grep -cE 'memory_group(=|":)true' <<<"$serving" || true)
  # Every in-memory shard on a Raft broker is served by the engine itself.
  on_engine=$(grep -cE 'engine(=|":)"raft"' <<<"$serving" || true)
  echo "memory check: $side $cell round $round: stream perf durable: false, $grouped in-memory shard opens as memory groups, $on_engine served by the Raft engine"
  case "${engine:-default}:$grouped" in
    raft:0) echo "::error::asked for raft but no in-memory shard was served as a memory group" >&2; exit 1 ;;
    raft:*|hybrid:0|default:0) ;;
    *) echo "::error::asked for ${engine:-the release default} but $grouped in-memory shards were memory groups" >&2; exit 1 ;;
  esac
  markers=mem
fi
case "${engine:-default}:$markers" in
  raft:0) echo "asked for raft but no shard directory carries the raft marker" >&2; exit 1 ;;
  raft:*|hybrid:0) ;;
  default:0|default:mem|hybrid:mem) ;;
  *) echo "asked for ${engine:-the release default} but $markers shard directories carry the raft marker" >&2; exit 1 ;;
esac

if [ "$cluster_cache" = true ]; then
  # The stream's directories carry the marker either way, so check the cache's own.
  cache_markers=$(find "$work" -type f -path '*/caches/*' -name engine -exec grep -lx raft {} + 2>/dev/null | wc -l | tr -d ' ')
  grep -q '^cache perfcache: .*replication factor '"$rf"'$' "$work/up.log" \
    || { echo "::error::$side $cell round $round: the harness did not create perfcache at replication factor $rf" >&2; exit 1; }
  echo "cache check: $side $cell round $round: $cache_markers cache directories carry the raft marker"
  case "${engine:-default}:$cache_markers" in
    raft:0) echo "::error::asked for raft but no cache directory carries the raft marker" >&2; exit 1 ;;
  esac
fi

line=$(grep '^LOADGEN_JSON ' "$work/loadgen.out" | head -1 | cut -d' ' -f2-)
[ -n "$line" ] || { echo "no LOADGEN_JSON line" >&2; exit 1; }
# In cluster mode a client sends to the owner, so a forwarded send means it did not.
# A few forwards are a finding (#3474): keep the row and warn. Over 1% of acked sends the
# trial no longer measures direct publishing, so it fails. Acked 0 with any forward fails.
if [ "$use_cluster" = true ]; then
  fwd=$(jq -r '.forwarded_sends // 0' <<<"$line")
  acked=$(jq -r '.acked_sends // 0' <<<"$line")
  if [ "$fwd" -gt 0 ]; then
    share=$(awk -v f="$fwd" -v a="$acked" 'BEGIN { if (a > 0) printf "%.2f", f * 100 / a; else print "n/a" }')
    if [ "$acked" -le 0 ] || [ $((fwd * 100)) -gt "$acked" ]; then
      echo "::error::$side $cell round $round: cluster mode forwarded $fwd of $acked acked sends (${share}%, allowed: 1%)" >&2
      exit 1
    fi
    echo "::warning::$side $cell round $round: cluster mode forwarded $fwd of $acked acked sends (${share}%), see #3474" >&2
  fi
fi
if [ -n "$queue_total" ]; then
  # The group must have finished every record on a durable stream, or the trial did
  # not measure a full drain. The log tail past the records counts the shard's own
  # entries: on Raft that includes the group's claim and advance entries.
  grep -q '^stream perf: .*durable: true$' "$work/up.log" \
    || { echo "::error::$side $cell round $round: the harness did not create perf as a durable stream" >&2; exit 1; }
  read -r published acked in_flight undone tail_sum fails foreign dups <<<"$(jq -r '[.published, .acked, .group_in_flight,
      ([.group_committed[] | select(. == null)] | length), (.group_tail | add), .ack_failures,
      .foreign_records, .duplicate_records] | @tsv' <<<"$line")"
  [[ "$published $acked $in_flight $undone $tail_sum $fails $foreign $dups" =~ ^[0-9]+( [0-9]+){7}$ ]] \
    || { echo "::error::$side $cell round $round: the loadgen's queue row lacks the group fields" >&2; exit 1; }
  echo "group check: $side $cell round $round: engine ${engine:-release default}, durable stream, $queue_shards shard(s), acked $acked of $published records, $in_flight in flight, ack failures $fails, $foreign handed out that were not published, $dups handed out twice, log tail $tail_sum for $published records ($((tail_sum - published)) other entries)"
  if [ "$acked" -ne "$published" ] || [ "$in_flight" -ne 0 ] || [ "$undone" -ne 0 ]; then
    echo "::error::$side $cell round $round: the group did not finish the drain (acked $acked of $published, $in_flight in flight, $undone shard(s) without a cursor)" >&2
    exit 1
  fi
  # Offsets holding no record of this run do not count. The harness's own probe records
  # are among them, so they are only reported. A record handed out twice is a finding.
  if [ "$dups" -gt 0 ]; then
    echo "::warning::$side $cell round $round: the group handed out $dups records a second time at another offset" >&2
    grep -E '^queue: shard .* again' "$work/loadgen.err" | head -1 >&2 || true
  fi
  jq -c --arg side "$side" --arg cell "$cell" --argjson round "$round" --arg engine "$engine" \
    '{side: $side, cell: $cell, round: $round, engine: $engine,
      msg_s: .acked_throughput_msg_s, p50_us: .poll_ack_latency_us.p50, p99_us: .poll_ack_latency_us.p99,
      poll_batch: .poll_batch, consumers: .consumers, shards: .shards, acked: .acked,
      poll_phase_p99_us: .poll_phase_us.p99, ack_phase_p99_us: .ack_phase_us.p99,
      poll_phase_p50_us: .poll_phase_us.p50, ack_phase_p50_us: .ack_phase_us.p50,
      published: .published, polls: .polls, redeliveries: .redeliveries, ack_failures: .ack_failures,
      foreign_records: .foreign_records, duplicate_records: .duplicate_records,
      group_tail: .group_tail, drain_msg_s: .drain_throughput_msg_s}' <<<"$line" >>"$results"
elif [ "$cluster_cache" = true ]; then
  for op in put get; do
    jq -c --arg side "$side" --arg cell "${cell/-cache-/-cache-$op-}" --argjson round "$round" --arg engine "$engine" --arg op "$op" \
      '{side: $side, cell: $cell, round: $round, engine: $engine,
        msg_s: .[$op].throughput_op_s, p50_us: .[$op].latency_us.p50, p99_us: .[$op].latency_us.p99,
        n: .[$op].n, concurrency: .concurrency}' <<<"$line" >>"$results"
  done
elif [ -n "${FANOUT_TOTAL:-}" ]; then
  jq -c --arg side "$side" --arg cell "$cell" --argjson round "$round" --arg engine "$engine" \
    '{side: $side, cell: $cell, round: $round, engine: $engine,
      msg_s: .delivered_throughput_msg_s, publish_msg_s: .publish_throughput_msg_s,
      p50_us: .delivery_latency_us.p50, p99_us: .delivery_latency_us.p99,
      received_per_sub: .healthy_received_per_sub, expected_per_sub: .expected_per_sub}' <<<"$line" >>"$results"
else
  jq -c --arg side "$side" --arg cell "$cell" --argjson round "$round" --arg engine "$engine" \
    --argjson cluster "$use_cluster" --argjson target "${ingest_rate:-null}" \
    '{side: $side, cell: $cell, round: $round, engine: $engine, cluster: $cluster,
      target_msg_s: $target,
      forwarded_sends: .forwarded_sends, acked_sends: .acked_sends,
      msg_s: (.acked_throughput_msg_s // .throughput_msg_s),
      p50_us: .batch_ack_latency_us.p50, p99_us: .batch_ack_latency_us.p99, failed_sends: .failed_sends,
      failed_send_reasons: .failed_send_reasons, first_failed_send_ms: .first_failed_send_ms}' <<<"$line" >>"$results"
fi
