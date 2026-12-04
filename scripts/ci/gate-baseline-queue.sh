#!/usr/bin/env bash
# Give a baseline's felix-loadgen the head's queue scenario, so the queue cells
# drive both sides with the same consumer and report the same row. Copies the
# head's scenario file and applies gate-baseline-queue.patch for the flags
# (--poll-batch, --consumers, --shards). Changes nothing on a loadgen that
# already has --poll-batch, and fails if the patch does not apply.
#
#   gate-baseline-queue.sh <baseline checkout>
set -euo pipefail

base=${1:?baseline checkout}
here=$(cd "$(dirname "$0")/../.." && pwd)
src=crates/testing/felix-loadgen/src
grep -q -- '--poll-batch' "$base/$src/args.rs" && exit 0

cp "$here/$src/scenarios/queue.rs" "$base/$src/scenarios/queue.rs"
mkdir -p "$base/$src/scenarios/queue"
cp "$here/$src/scenarios/queue/tests.rs" "$base/$src/scenarios/queue/tests.rs"
git -C "$base" apply "$here/scripts/ci/gate-baseline-queue.patch"
grep -q -- '--poll-batch' "$base/$src/args.rs"
