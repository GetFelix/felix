#!/usr/bin/env bash
# Gives the baseline's checkout what the gate's cells need from the head: the up flags
# the cluster harness lacked before 0.7, and the in-memory, queue and paced-load scenarios
# in its loadgen. gate-perf.yml and scripts/perf/gate-perf-vm.sh both call it.
#
#   gate-baseline-patch.sh <baseline checkout>
set -euo pipefail

base=${1:?baseline checkout}
here=$(cd "$(dirname "$0")/../.." && pwd)

# The baseline starts its own brokers with its own harness: head's waits for Raft
# leaders a hybrid broker never opens. Releases before `up` took --stream and
# --replication-factor get them from a patch.
if ! grep -q -- '--replication-factor' "$base/crates/testing/felix-cluster/src/bin/felix-cluster/lifecycle.rs"; then
  git -C "$base" apply "$here/scripts/ci/gate-baseline-up-flags.patch"
fi
# The in-memory cells need --in-memory on the baseline's harness too.
"$here/scripts/ci/gate-baseline-in-memory.sh" "$base"
# The queue cells need the head's queue scenario in the baseline's loadgen.
"$here/scripts/ci/gate-baseline-queue.sh" "$base"
# The paced fanout cell needs the head's pubsub --rate in it too.
"$here/scripts/ci/gate-baseline-fanout-rate.sh" "$base"
# The paced rf3 cell needs the same for ingest.
"$here/scripts/ci/gate-baseline-ingest-rate.sh" "$base"
