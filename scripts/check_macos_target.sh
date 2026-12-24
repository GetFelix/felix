#!/usr/bin/env bash
# Fails if a macOS library, or any object in a static one, was built for a newer
# macOS than the release libraries support: 11.0 on arm64 and 10.14 on x64.
#
#   scripts/check_macos_target.sh <osx-arm64|osx-x64> <library>...
set -euo pipefail

case "$1" in
  osx-arm64) floor=11.0 ;;
  osx-x64) floor=10.14 ;;
  *) echo "$1 is not a macOS platform" >&2; exit 1 ;;
esac
shift
for library in "$@"; do
  # An object says it in LC_BUILD_VERSION (minos) or LC_VERSION_MIN_MACOSX (version).
  targets="$(otool -l "$library" | awk '
    $1 == "cmd" { min = $2 == "LC_VERSION_MIN_MACOSX" }
    $1 == "minos" || (min && $1 == "version") { print $2 }' | sort -V | uniq -c)"
  newest="$(awk 'END { print $2 }' <<<"$targets")"
  echo "$library: built for macOS $newest or later"
  # Empty is a library that this did not understand.
  if [ -z "$newest" ] || [ "$(printf '%s\n%s\n' "$newest" "$floor" | sort -V | tail -n 1)" != "$floor" ]; then
    echo "$library needs macOS '$newest', newer than $floor. Objects by target:" >&2
    echo "$targets" >&2
    exit 1
  fi
done
