#!/usr/bin/env bash
# Runs a cargo command on felix-capi the way a release builds it. Run it from
# the source tree.
#
#   scripts/libfelix_cargo.sh <rid> build|rustc <cargo args...>
#
# On Linux the link and the C dependencies go through zig against glibc 2.28,
# as the Node addon's do, so the libraries load on distributions older than the
# build machine. That needs scripts/ci/requirements/zigbuild.txt installed. The
# libraries are copied to target/release, where the other platforms leave them.
#
# On macOS the C dependencies are compiled for the oldest macOS the libraries
# support, and not for the one of the build machine. check_macos_target.sh checks.
set -euo pipefail

rid="$1"
sub="$2"
shift 2
case "$rid" in
  linux-x64) triple=x86_64-unknown-linux-gnu ;;
  linux-arm64) triple=aarch64-unknown-linux-gnu ;;
  # SecTrustEvaluateWithError, which rustls-platform-verifier calls, came with 10.14.
  osx-x64) export MACOSX_DEPLOYMENT_TARGET=10.14; exec cargo "$sub" "$@" ;;
  osx-arm64) export MACOSX_DEPLOYMENT_TARGET=11.0; exec cargo "$sub" "$@" ;;
  *) exec cargo "$sub" "$@" ;;
esac

case "$sub" in
  build)
    cargo-zigbuild zigbuild --target "$triple.2.28" "$@"
    target="${CARGO_TARGET_DIR:-target}"
    mkdir -p "$target/release"
    cp "$target/$triple/release/libfelix.so" "$target/$triple/release/libfelix.a" "$target/release/" ;;
  *) exec cargo-zigbuild "$sub" --target "$triple.2.28" "$@" ;;
esac
