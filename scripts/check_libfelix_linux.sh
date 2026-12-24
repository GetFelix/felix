#!/usr/bin/env bash
# Links a Linux libfelix archive both ways inside an older distribution, with
# the commands in its LINKING.txt, and runs the results. The static library has
# no symbol versions to read, so only a link there shows what it needs.
#
#   scripts/check_libfelix_linux.sh <archive.tar.gz> <image>
set -euo pipefail

archive="$1"
image="$2"
repo="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d)"
tar -xzf "$archive" -C "$work"
cp "$repo/crates/sdk/felix-capi/tests/c/archive_smoke.c" "$work/"

docker run --rm -v "$work:/work" "$image" sh -euc '
  if command -v apt-get >/dev/null; then
    apt-get update -qq
    apt-get install -y -qq gcc libc6-dev >/dev/null
  else
    dnf install -y -q gcc >/dev/null
  fi
  ldd --version | head -n 1
  cd /work/libfelix-*/
  cp ../archive_smoke.c app.c
  shared="$(sed -n "/^Shared (/{n;p;}" LINKING.txt)"
  static="$(sed -n "/^Static (/{n;p;}" LINKING.txt)"
  eval "$shared -pthread -o shared"
  eval "$static -pthread -o static"
  ./shared
  ./static
  echo "linked and ran both ways"
'
