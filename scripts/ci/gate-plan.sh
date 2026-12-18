#!/usr/bin/env bash
# Runs the Plan step of .github/workflows/gate-perf.yml on this machine, so the cell table,
# the cells that run only when named and every input check are the workflow's own. Prints the
# step's outputs (specs=, targets=, cells=, head_env=, matrix=) on stdout.
#
# Inputs by environment, named as in the workflow: BASELINE, SECONDS_PER_TRIAL, CELLS, ROUNDS,
# BASELINE_ENGINE, HEAD_ENV, IN_FLIGHT, CLUSTER. Used by scripts/perf/raft-parity/azure.sh gate.
set -euo pipefail
cd "$(dirname "$0")/../.."
wf=.github/workflows/gate-perf.yml
script=$(mktemp "${TMPDIR:-/tmp}/gate-plan.XXXXXX")
outputs=$(mktemp "${TMPDIR:-/tmp}/gate-plan-out.XXXXXX")
work=$(mktemp -d "${TMPDIR:-/tmp}/gate-plan-dir.XXXXXX")
trap 'rm -rf "$script" "$outputs" "$work"' EXIT
awk '
  /^      - name: Plan$/ { plan = 1; next }
  plan && /^        run: \|$/ { run = 1; next }
  run && /^ {0,9}[^ ]/ { exit }
  run { sub(/^          /, ""); print }
' "$wf" > "$script"
[ -s "$script" ] || { echo "could not read the Plan step from $wf" >&2; exit 1; }
# Run from a scratch directory: the step writes its summary files next to the cwd.
cd "$work"
env BASELINE="${BASELINE:-v0.7.3}" SECONDS_PER_TRIAL="${SECONDS_PER_TRIAL:-30}" CELLS="${CELLS:-}" \
  ROUNDS="${ROUNDS:-ladder}" BASELINE_ENGINE="${BASELINE_ENGINE:-}" HEAD_ENV="${HEAD_ENV:-}" \
  IN_FLIGHT="${IN_FLIGHT:-}" PARALLEL=false CLUSTER="${CLUSTER:-on}" \
  GITHUB_OUTPUT="$outputs" GITHUB_STEP_SUMMARY=/dev/null bash -e "$script" >&2
cat "$outputs"
