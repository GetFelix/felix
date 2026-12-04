#!/usr/bin/env bash
# Exit 0 if the given felix-loadgen lists --cluster in its help. The help goes to
# stderr and exits non-zero, so the text is captured and the exit code ignored.
#
#   loadgen-supports-cluster.sh <felix-loadgen binary>
set -uo pipefail
help=$("${1:?felix-loadgen binary}" --help 2>&1 || true)
grep -q -- '--cluster' <<<"$help"
