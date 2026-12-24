#!/usr/bin/env bash
# Fails if a Linux binary needs a glibc newer than 2.28, the oldest one the
# release libraries support.
#
#   scripts/check_glibc.sh <binary>...
set -euo pipefail

floor=2.28
for binary in "$@"; do
  # No match fails the script too: a binary with no versioned symbol is not
  # one this check understood.
  newest="$(objdump -T "$binary" | grep -oE 'GLIBC_[0-9]+(\.[0-9]+)+' | sed 's/GLIBC_//' | sort -Vu | tail -n 1)"
  echo "$binary: newest glibc symbol $newest"
  if [ "$(printf '%s\n%s\n' "$newest" "$floor" | sort -V | tail -n 1)" != "$floor" ]; then
    echo "$binary needs glibc $newest, newer than $floor" >&2
    exit 1
  fi
done
