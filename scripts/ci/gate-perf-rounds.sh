#!/usr/bin/env bash
# The round loop of the performance A/B (docs/release-gate.md, section 3): runs every cell
# on both sides and the A/A baseline, alternating positions each round, and takes undecided
# cells up the 6/12/24 ladder. .github/workflows/gate-perf.yml and scripts/perf/gate-perf-vm.sh
# both call it, so a hosted run and a dedicated VM follow the same rules.
#
# Needs $GATE_DIR/{baseline,head} each holding felix-broker, felix-cluster and felix-loadgen
# (plus felix-controlplane for cache and standalone cells). Appends one row per trial to
# $GATE_DIR/results.jsonl. Inputs by environment:
#   BASELINE, SECONDS_PER_TRIAL, CELL_SPECS ("name:rf:payload:batch ..."), TARGETS ("6 12 24"),
#   BASELINE_ENGINE, HEAD_ENV, IN_FLIGHT, CLUSTER (on|off), UP_LOG_DIR, CAPTURE_DIR,
#   FELIX_DURABLE_FSYNC_MODE and FELIX_DURABLE_FSYNC_INTERVAL_MS.
# GATE_CELL names the script that runs one trial (default scripts/ci/gate-perf-cell.sh, same
# arguments). GATE_REMOTE=1 says the binaries are on other machines, so the local loadgen
# check is skipped and that script makes it; scripts/perf/raft-parity/azure.sh gate uses both.
# GATE_DIR defaults to /tmp/felix-gate. GITHUB_STEP_SUMMARY is optional.
set -euo pipefail
cd "$(dirname "$0")/../.."
GATE_DIR=${GATE_DIR:-/tmp/felix-gate}
GATE_CELL=${GATE_CELL:-scripts/ci/gate-perf-cell.sh}
summary=${GITHUB_STEP_SUMMARY:-/dev/null}
results="$GATE_DIR/results.jsonl"
: > "$results"
# Real clients go straight to each shard's leader. With cluster on, a
# side whose loadgen cannot do that fails the run: no quiet fallback to
# plain connections, which would measure forwarding instead.
if [ "$CLUSTER" = on ]; then
  for side in baseline head; do
    [ "${GATE_REMOTE:-0}" != 1 ] || continue
    ref=head; [ "$side" = baseline ] && ref=$BASELINE
    scripts/ci/loadgen-supports-cluster.sh "$GATE_DIR/$side/felix-loadgen" \
      || { echo "::error::the $side felix-loadgen ($ref) has no --cluster, so ingest cannot go to shard leaders. Dispatch with cluster=off to compare through plain connections."; exit 1; }
  done
  echo "Ingest cluster mode: on, publishes go straight to each shard's leader." | tee -a "$summary"
else
  echo "**Ingest cluster mode: off. Publishes go through plain connections and are forwarded through non-owners.**" | tee -a "$summary"
fi
export CLUSTER
active=$CELL_SPECS
done_rounds=0
for target in $TARGETS; do
  for round in $(seq $((done_rounds + 1)) "$target"); do
    echo "::group::Round $round of $target"
    # Head always runs in the middle slot; the two baseline runs swap
    # around it, so no side gains from its position. baseline_aa is
    # the baseline again, with its own side name.
    if [ $((round % 2)) -eq 1 ]; then sides="baseline head baseline_aa"; else sides="baseline_aa head baseline"; fi
    for cell in $active; do
      IFS=: read -r name rf payload batch <<<"$cell"
      # A queue cell drains 300 records per poll batch, 3,000 to 60,000.
      queue_total=
      if [[ "$name" == queue-* ]]; then
        queue_total=$((batch * 300)); [ "$queue_total" -ge 3000 ] || queue_total=3000; [ "$queue_total" -le 60000 ] || queue_total=60000
      fi
      # A fanout cell sends 200,000 records unacked to 4 subscribers. The
      # paced one holds the publisher at 10,000 a second, under what both
      # sides ingest, so its p99 is the delivery path and not the backlog.
      fanout_total=; fanout_rate=
      case "$name" in
        fanout-1k) fanout_total=200000 ;;
        fanout-1k-paced) fanout_total=200000; fanout_rate=10000 ;;
      esac
      # Under what a 400 MB/s disk takes from three brokers, so p99 is
      # the write path and not the disk's queue (#3899).
      ingest_rate=; [ "$name" != rf3-1k-paced ] || ingest_rate=100000
      for side in $sides; do
        dir=$GATE_DIR/${side%_aa}
        # Head's brokers run Raft. The baseline's own harness starts
        # its brokers on its release default unless baseline_engine
        # names one (a Raft-only baseline refuses an empty engine).
        if [ "$dir" = "$GATE_DIR/head" ]; then side_engine=raft side_env=$HEAD_ENV; else side_engine=$BASELINE_ENGINE side_env=; fi
        INGEST_RATE=$ingest_rate QUEUE_TOTAL=$queue_total FANOUT_TOTAL=$fanout_total FANOUT_RATE=$fanout_rate BROKER_ENV=$side_env ENGINE=$side_engine "$GATE_CELL" "$dir" "$side" "$name" "$rf" "$payload" "$batch" \
          "$SECONDS_PER_TRIAL" "$round" "$results" \
          || echo "::warning::$side $name round $round failed"
      done
    done
    echo "::endgroup::"
  done
  done_rounds=$target
  # Exit 2 means some cell is undecided; 1 is a fail, which is final.
  # RF 1 cells are judged by the 0.8.0 single-node allowance against a
  # v0.7.x baseline only (docs/release-gate.md, "Single node in 0.8.0").
  allow=; case "$BASELINE" in v0.7.*) allow=--single-node-allowance ;; esac
  python3 scripts/ci/gate_perf.py compare "$results" --aa $allow --json "$GATE_DIR/stage.json" >/dev/null || true
  undecided=$(jq -r '[.verdicts[] | select(.status == "undecided" and (.informational | not)) | .cell] | unique | .[]' "$GATE_DIR/stage.json")
  [ -n "$undecided" ] || break
  next=
  for cell in $active; do
    grep -qxF "${cell%%:*}" <<<"$undecided" && next="$next $cell"
  done
  active=$next
  echo "After $target rounds undecided: $(echo $undecided)" | tee -a "$summary"
done
