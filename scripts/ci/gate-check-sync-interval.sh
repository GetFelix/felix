#!/usr/bin/env bash
# Fail unless every broker really runs with the sync interval a gate trial is labelled with.
#
#   gate-check-sync-interval.sh <ms> <environ file>...
#
# The files are /proc/<pid>/environ of the brokers.
set -euo pipefail

want=${1:?sync interval ms}; shift
[ "$#" -gt 0 ] || { echo "no broker environment to check" >&2; exit 2; }
name=FELIX_CONTROLPLANE_SYNC_INTERVAL_MS
for file in "$@"; do
  env=$(tr '\0' '\n' <"$file") || { echo "cannot read $file" >&2; exit 1; }
  got=$(sed -n "s/^$name=//p" <<<"$env")
  [ "$got" = "$want" ] || { echo "$file: broker runs with $name=${got:-unset}, the trial asked for $want" >&2; exit 1; }
done
