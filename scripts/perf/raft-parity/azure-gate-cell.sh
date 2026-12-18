#!/usr/bin/env bash
# One trial of the release gate on the three Azure VMs, in place of scripts/ci/gate-perf-cell.sh:
# the same arguments, the same loadgen settings and the same result row, but the brokers run
# on separate machines instead of as one felix-cluster on a single host. scripts/ci/gate-perf-rounds.sh
# calls it (GATE_CELL=this script, GATE_REMOTE=1), azure.sh gate sets that up.
#
#   azure-gate-cell.sh <bin dir> <side> <cell> <rf> <payload bytes> <batch> <secs> <round> <results.jsonl>
#
# <bin dir> is only read for its name (head or baseline): the binaries are the ones azure.sh
# build installed on the boxes. Side head runs the Raft engine from bin/, side baseline and
# baseline_aa the release from bin-baseline/ with its own loadgen. Cells: ingest at RF 1
# (broker on box 2, loadgen on box 3) or RF 3 (a broker on every box, loadgen on box
# 1+((round-1) mod 3), both sides of a round on the same one), the fanout cell and the
# queue cell (an RF 3 stream drained through one consumer group). The control plane is
# always on box 1. mem and cache cells are not run here.
#
# Environment as in gate-perf-cell.sh: ENGINE (raft for head, empty for the baseline),
# BROKER_ENV, IN_FLIGHT, CLUSTER, INGEST_RATE, FANOUT_TOTAL, FANOUT_RATE, FANOUT,
# FELIX_DURABLE_FSYNC_MODE and FELIX_DURABLE_FSYNC_INTERVAL_MS, UP_LOG_DIR. Plus GATE_RUNID
# (names the run directory on the boxes) and PARITY_STATE, PARITY_PROVIDER=azure for hosts.sh.
set -euo pipefail

bin=${1:?bin dir}; side=${2:?side}; cell=${3:?cell}; rf=${4:?replication factor}
payload=${5:?payload bytes}; batch=${6:?batch}; secs=${7:?seconds}; round=${8:?round}
results=${9:?results file}
: "$bin"   # only the name matters here; see the header

here="$(cd "$(dirname "$0")" && pwd)"
export PARITY_PROVIDER=azure
# shellcheck source=hosts.sh
. "$here/hosts.sh"
R=/mnt/build/raft-parity
RUNID=${GATE_RUNID:?GATE_RUNID names the run directory}
CP_BOX=1

fail() { echo "::error::$side $cell round $round: $*" >&2; exit 1; }
[[ "$rf" =~ ^[13]$ ]] || { echo "azure-gate-cell runs rf 1 and 3 cells, not $rf ($cell)" >&2; exit 2; }
queue_total=${QUEUE_TOTAL:-}
queue_consumers=${QUEUE_CONSUMERS:-1}; queue_shards=${QUEUE_SHARDS:-1}
if [ -n "$queue_total" ]; then
  [ -z "${FANOUT_TOTAL:-}" ] || { echo "QUEUE_TOTAL and FANOUT_TOTAL pick different scenarios" >&2; exit 2; }
  for n in "$queue_total" "$queue_consumers" "$queue_shards"; do
    [[ "$n" =~ ^[1-9][0-9]{0,7}$ ]] || { echo "QUEUE_TOTAL, QUEUE_CONSUMERS and QUEUE_SHARDS must be numbers" >&2; exit 2; }
  done
fi
case "$cell" in *-cache-*) echo "azure-gate-cell has no cache cells" >&2; exit 2 ;; esac
ingest_rate=${INGEST_RATE:-}
[ -z "$ingest_rate" ] || [[ "$ingest_rate" =~ ^[1-9][0-9]{0,7}$ ]] || { echo "INGEST_RATE must be a number" >&2; exit 2; }
[ -z "$ingest_rate" ] || [ -z "${FANOUT_TOTAL:-}${QUEUE_TOTAL:-}" ] || { echo "INGEST_RATE is for ingest only" >&2; exit 2; }
[ -z "${FANOUT_RATE:-}" ] || [[ "$FANOUT_RATE" =~ ^[1-9][0-9]{0,7}$ ]] || { echo "FANOUT_RATE must be a number" >&2; exit 2; }
cluster_mode=${CLUSTER:-on}
case "$cluster_mode" in on|off) ;; *) echo "CLUSTER must be on or off" >&2; exit 2 ;; esac
in_flight=8; publishers=4
if [ -n "${IN_FLIGHT:-}" ]; then
  [[ "$IN_FLIGHT" =~ ^[1-9][0-9]{0,2}$ ]] || { echo "IN_FLIGHT must be a number" >&2; exit 2; }
  in_flight=$IN_FLIGHT; publishers=1
fi

# head runs Raft; the baseline is a release with no engine switch (v0.7.x has no
# FELIX_SHARD_ENGINE, and a baseline given one would not be the release default).
engine=${ENGINE:-}
case "$side" in
  head) [ "$engine" = raft ] || { echo "side head runs ENGINE=raft, not '${engine}'" >&2; exit 2; }
        node_side=raft; bindir=$R/bin; lg_env=$PARITY_ENV-raft ;;
  baseline|baseline_aa) [ -z "$engine" ] || { echo "the baseline release has no engine switch; BASELINE_ENGINE must be empty" >&2; exit 2; }
        node_side=baseline; bindir=$R/bin-baseline; lg_env=$PARITY_ENV-baseline ;;
  *) echo "unknown side $side" >&2; exit 2 ;;
esac

# BROKER_ENV: the gate's own checks, then joined with | so it travels as one ssh word.
broker_env=()
read -ra broker_env <<<"${BROKER_ENV:-}"
extra="FELIX_DURABLE_PREALLOCATE=false|FELIX_DURABLE_FSYNC_INTERVAL_MS=${FELIX_DURABLE_FSYNC_INTERVAL_MS:-250}"
for kv in ${broker_env[@]+"${broker_env[@]}"}; do
  [[ "$kv" =~ ^[A-Z][A-Z0-9_]*=[A-Za-z0-9_.:/+@%=,-]*$ ]] || { echo "BROKER_ENV needs KEY=VALUE pairs of plain characters" >&2; exit 2; }
  extra="$extra|$kv"
done
fsync=${FELIX_DURABLE_FSYNC_MODE:-periodic}

if [ "$rf" = 1 ]; then brokers=(2); lg=3; cons=Leader; else brokers=(1 2 3); lg=$(( (round - 1) % 3 + 1 )); cons=Quorum; fi
dir=$R/run/$RUNID/$side-$cell-r$round
raw() { host_raw "$@"; }
on() { local b=$1; shift; host_raw "$b" "bash $R/node.sh $*"; }

cleanup() {
  set +e
  local b
  for b in 1 2 3; do
    if [ -n "${UP_LOG_DIR:-}" ]; then
      mkdir -p "$UP_LOG_DIR"
      on "$b" logs "$dir" 2>/dev/null | gzip -c > "$UP_LOG_DIR/$side-$cell-r$round.box$b.log.gz"
    fi
    on "$b" stop "$dir" >/dev/null 2>&1
    on "$b" wipe "$dir" >/dev/null 2>&1
  done
}
trap cleanup EXIT

read -r _ cp_ip _ < <(host_info "$CP_BOX")
ips=()
for b in 1 2 3; do read -r _ ip _ < <(host_info "$b"); ips[$b]=$ip; done

# Checked before anything starts, on the box that sends: a loadgen from before the flag
# rejects it, and a quiet fallback to plain connections would measure forwarding.
use_cluster=false
if [ -z "${FANOUT_TOTAL:-}" ] && [ -z "$queue_total" ] && [ "$cluster_mode" = on ]; then
  raw "$lg" "$bindir/felix-loadgen --help 2>&1 | grep -q -- --cluster" \
    || fail "the $side felix-loadgen has no --cluster, so $cell cannot publish to shard leaders"
  use_cluster=true
fi

on "$CP_BOX" cp "$dir" "$node_side" > /dev/null || fail "control plane did not start"
on "$CP_BOX" seed "$dir" 3 || fail "seeding failed"
for b in "${brokers[@]}"; do
  raw "$CP_BOX" "cat $dir/tokens/node-$b.jwt" | on "$b" put "$dir/node.jwt"
  raw "$CP_BOX" "cat $dir/tokens/node-$b.refresh" | on "$b" put "$dir/node.refresh"
done
[ "$lg" = "$CP_BOX" ] || raw "$CP_BOX" "cat $dir/tokens/client.jwt" | on "$lg" put "$dir/tokens/client.jwt"
pids=()
for b in "${brokers[@]}"; do
  on "$b" broker "$dir" "$b" "$cp_ip" "$node_side" "$fsync" "'$extra'" > /dev/null &
  pids+=($!)
done
for p in "${pids[@]}"; do wait "$p" || fail "a broker did not start"; done
nshards=1; [ -z "$queue_total" ] || nshards=$queue_shards
on "$CP_BOX" stream "$dir" perf "$nshards" "$cons" "$rf" || fail "creating the stream failed"

st=
ok=0
for ((i = 0; i < 180; i += 3)); do
  st=$(on "$CP_BOX" repl "$dir" 2>/dev/null || true)
  case "$st" in "under=0 shards=$nshards "*) ok=1; break ;; esac
  sleep 3
done
[ "$ok" = 1 ] || fail "the stream never became fully replicated ($st)"

# The engine, from the broker's own environment and the marker only a Raft shard writes.
markers=0
for b in "${brokers[@]}"; do
  e=$(on "$b" engine "$dir")
  if [ "$side" = head ]; then
    for ((i = 0; i < 60; i++)); do
      case "$e" in "env=raft raft_dirs="[1-9]*" alive=1") break ;; esac
      sleep 0.5; e=$(on "$b" engine "$dir")
    done
    case "$e" in "env=raft raft_dirs="[1-9]*" alive=1") ;; *) fail "box $b is not serving Raft: $e" ;; esac
  else
    [ "$e" = "env= raft_dirs=0 alive=1" ] || fail "box $b is not the plain release: $e"
  fi
  markers=$((markers + 1))
done
echo "engine check: $side $cell round $round: ${ENGINE:-the release default} on $markers broker(s)"
sleep 5

lgbrokers=
for b in "${brokers[@]}"; do lgbrokers="$lgbrokers,${ips[$b]}:15000"; done
lgbrokers=${lgbrokers#,}
send_batch=$batch
[ -z "$queue_total" ] || send_batch=64   # <batch> is the poll batch; the untimed enqueue sends 64 a batch
common=(--brokers "$lgbrokers" --environment "$lg_env" --stream perf --payload-bytes "$payload" --batch "$send_batch")
if [ -n "$queue_total" ]; then
  load=(--scenario queue --poll-batch "$batch" --consumers "$queue_consumers" --shards "$queue_shards"
        --warmup $((queue_total / 10)) --total "$queue_total")
  limit=900
  echo "loadgen mode: $side $cell round $round queue: poll batch $batch, $queue_consumers consumer(s) on each of $queue_shards shard(s), $queue_total records"
elif [ -n "${FANOUT_TOTAL:-}" ]; then
  load=(--scenario pubsub --fanout "${FANOUT:-4}" --warmup 2000 --total "$FANOUT_TOTAL")
  [ -z "${FANOUT_RATE:-}" ] || load+=(--rate "$FANOUT_RATE")
  limit=900
else
  load=(--scenario ingest --in-flight "$in_flight" --concurrency "$publishers" --duration-secs "$secs")
  [ "$use_cluster" = false ] || load+=(--cluster)
  [ -z "$ingest_rate" ] || load+=(--rate "$ingest_rate")
  limit=$((secs + 240))
  echo "loadgen mode: $side $cell round $round cluster=$use_cluster (CLUSTER=$cluster_mode)"
fi
echo "loadgen: $side $cell round $round on box $lg, brokers on ${brokers[*]}"
out=$(on "$lg" loadgen "$dir" "$limit" "${common[@]}" "${load[@]}") || { echo "$out" | tail -20 >&2; fail "loadgen failed"; }
line=$(grep '^LOADGEN_JSON ' <<<"$out" | head -1 | cut -d' ' -f2-)
[ -n "$line" ] || fail "no LOADGEN_JSON line"

if [ "$use_cluster" = true ]; then
  fwd=$(jq -r '.forwarded_sends // 0' <<<"$line")
  acked=$(jq -r '.acked_sends // 0' <<<"$line")
  if [ "$fwd" -gt 0 ]; then
    if [ "$acked" -le 0 ] || [ $((fwd * 100)) -gt "$acked" ]; then
      fail "cluster mode forwarded $fwd of $acked acked sends (allowed: 1%)"
    fi
    echo "::warning::$side $cell round $round: cluster mode forwarded $fwd of $acked acked sends, see #3474" >&2
  fi
fi

if [ -n "$queue_total" ]; then
  # The group must have finished every record, or the trial did not measure a full drain.
  read -r published acked in_flight undone fails foreign dups <<<"$(jq -r '[.published, .acked, .group_in_flight,
      ([.group_committed[] | select(. == null)] | length), .ack_failures, .foreign_records, .duplicate_records] | @tsv' <<<"$line")"
  [[ "$published $acked $in_flight $undone $fails $foreign $dups" =~ ^[0-9]+( [0-9]+){6}$ ]] \
    || fail "the loadgen's queue row lacks the group fields"
  echo "group check: $side $cell round $round: acked $acked of $published records, $in_flight in flight, ack failures $fails, $foreign foreign, $dups handed out twice"
  if [ "$acked" -ne "$published" ] || [ "$in_flight" -ne 0 ] || [ "$undone" -ne 0 ]; then
    fail "the group did not finish the drain (acked $acked of $published, $in_flight in flight, $undone shard(s) without a cursor)"
  fi
  [ "$dups" -le 0 ] || echo "::warning::$side $cell round $round: the group handed out $dups records a second time" >&2
  jq -c --arg side "$side" --arg cell "$cell" --argjson round "$round" --arg engine "$engine" \
    '{side: $side, cell: $cell, round: $round, engine: $engine,
      msg_s: .acked_throughput_msg_s, p50_us: .poll_ack_latency_us.p50, p99_us: .poll_ack_latency_us.p99,
      poll_batch: .poll_batch, consumers: .consumers, shards: .shards, acked: .acked,
      poll_phase_p99_us: .poll_phase_us.p99, ack_phase_p99_us: .ack_phase_us.p99,
      poll_phase_p50_us: .poll_phase_us.p50, ack_phase_p50_us: .ack_phase_us.p50,
      published: .published, polls: .polls, redeliveries: .redeliveries, ack_failures: .ack_failures,
      foreign_records: .foreign_records, duplicate_records: .duplicate_records,
      group_tail: .group_tail, drain_msg_s: .drain_throughput_msg_s}' <<<"$line" >>"$results"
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
