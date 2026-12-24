#!/usr/bin/env bash
# Builds libfelix and puts the shared library where cgo can link it:
#
#   source sdks/go/build-native.sh [--release | --library <built library>]
#   go -C sdks/go test ./...
#
# Sourced, it also sets CGO_LDFLAGS and GOFLAGS (and PATH on Windows) for this
# shell, so that Go links this library and not a published one. The library is
# copied out of target/ because the static one beside it there
# would win on Windows, and because macOS records a build path in it.

_felix_go="$(cd "$(dirname "${BASH_SOURCE[0]:-$0}")" && pwd)"
_felix_repo="$(cd "$_felix_go/../.." && pwd)"
_felix_lib="$_felix_go/.native"

_felix_build() (
  set -euo pipefail
  mkdir -p "$_felix_lib"
  if [ "${1:-}" = --library ]; then
    target="$(cd "$(dirname "$2")" && pwd)"
  else
    profile=debug
    if [ "${1:-}" = --release ]; then profile=release; fi
    target="${CARGO_TARGET_DIR:-$_felix_repo/target}/$profile"
    cd "$_felix_repo"
    # shellcheck disable=SC2086 # empty or one flag
    cargo build --locked ${1:-} -p felix-capi
  fi
  case "$(uname -s)" in
    Darwin)
      cp "$target/libfelix.dylib" "$_felix_lib/"
      install_name_tool -id @rpath/libfelix.dylib "$_felix_lib/libfelix.dylib"
      codesign --force --sign - "$_felix_lib/libfelix.dylib" ;;
    Linux) cp "$target/libfelix.so" "$_felix_lib/" ;;
    *) cp "$target/felix.dll" "$_felix_lib/" ;;
  esac
)

if _felix_build "$@"; then
  case "$(uname -s)" in
    Darwin | Linux) export CGO_LDFLAGS="-L$_felix_lib -Wl,-rpath,$_felix_lib" ;;
    *)
      export CGO_LDFLAGS="-L$(cygpath -m "$_felix_lib")"
      export PATH="$_felix_lib:$PATH" ;;
  esac
  export GOFLAGS="-tags=felixexternal"
  echo "CGO_LDFLAGS=$CGO_LDFLAGS GOFLAGS=$GOFLAGS"
else
  echo "libfelix was not built" >&2
  false
fi
