#!/usr/bin/env bash
# A cluster that holds 2,000 idle shards beside 6 busy ones, with an ingest run against the busy
# ones. Shows which side's publisher gets no acks, and the error it prints (issue 3690).
#
#   gate-idle-ingest.sh <cluster bin dir> <loadgen bin dir> <engine raft|""> <out prefix>
set -uo pipefail
bin=${1:?cluster bin dir}; gen=${2:?loadgen bin dir}; engine=${3:-}; out=${4:?out prefix}
[ -z "$engine" ] || export FELIX_SHARD_ENGINE=$engine
work=$(mktemp -d); export TMPDIR=$work
export FELIX_DURABLE_PREALLOCATE=false
setsid "$bin/felix-cluster" up --nodes 3 --stream groups --shards 2006 --replication-factor 3 --census 900 >"$work/up.log" 2>&1 &
pid=$!
trap 'kill -TERM -- "-$pid" 2>/dev/null; sleep 5; kill -KILL -- "-$pid" 2>/dev/null; rm -rf "$work"' EXIT
for _ in $(seq 1 2400); do
  grep -q '^cluster up\.' "$work/up.log" && break
  kill -0 "$pid" 2>/dev/null || { echo "cluster exited"; tail -20 "$work/up.log"; exit 1; }
  sleep 1
done
grep -E '^census done|^cluster up' "$work/up.log" | tail -2
sleep 30
s=$work/felix-cluster.json
brokers=$(jq -r '[.nodes[].client_addr] | join(",")' "$s")
"$gen/felix-loadgen" --brokers "$brokers" --tenant "$(jq -r .tenant_id "$s")" --namespace "$(jq -r .namespace "$s")" \
  --token "$(jq -r .client_token "$s")" --environment idle-ingest --stream groups --scenario ingest \
  --payload-bytes 1024 --batch 16 --concurrency 8 --in-flight 4 --duration-secs 20 --keys 48 --shards 6 --cluster \
  >"$out.out" 2>"$out.err"
echo "loadgen exit $?"
tail -5 "$out.out" | cut -c1-400; tail -5 "$out.err" | cut -c1-600
