#!/usr/bin/env bash
# Writes the licences of the code in libfelix, for the Go modules that hold it:
#
#   scripts/ci/go_notices.sh <out dir>
#
# CI runs this on every pull request, so that a new crate without a licence file is
# found there. The archives of the C library do not wait for it.
set -euo pipefail

mkdir -p "$1"
out="$(cd "$1" && pwd)"
cd "$(dirname "$0")/../.."
while read -r platform target; do
  python3 -I scripts/third_party_notices.py felix-capi "$target" "$out/$platform.txt"
done <<'EOF'
linux_amd64 x86_64-unknown-linux-gnu
linux_arm64 aarch64-unknown-linux-gnu
darwin_amd64 x86_64-apple-darwin
darwin_arm64 aarch64-apple-darwin
windows_amd64 x86_64-pc-windows-msvc
windows_arm64 aarch64-pc-windows-msvc
EOF
cp "$(rustc --print sysroot)/share/doc/rust/COPYRIGHT-library.html" "$out/COPYRIGHT-rust-library.html"
