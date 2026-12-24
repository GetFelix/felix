#!/usr/bin/env bash
# Packages the felix-capi libraries already built in target/release into a
# release archive, then proves the archive links and loads both ways.
#
#   scripts/package_libfelix.sh <tag> <rid> <outdir> [source-dir]
#
# [source-dir] is the tree that was built, when it is not this one: a backfill
# builds an old tag's source with this script and smoke program.
#
# On Linux the libraries come from scripts/libfelix_cargo.sh, and are refused if
# they need a glibc newer than 2.28. On macOS they are refused if any object in
# them was built for a newer macOS than the libraries support.
#
# <rid> is the NuGet runtime id (linux-x64, osx-arm64, win-x64, ...). Writes
# libfelix-<tag>-<rid>.tar.gz (.zip on Windows) and its .sha256 to <outdir>.
# Windows needs cl on PATH (a Developer Command Prompt environment).
set -euo pipefail

tag="$1"
rid="$2"
# Resolved before anything changes directory: a relative <outdir> means the
# caller's working directory, not the source tree the build runs in.
mkdir -p "$3"
out="$(cd "$3" && pwd)"
repo="$(cd "$(dirname "$0")/.." && pwd)"
src="$(cd "${4:-$repo}" && pwd)"
crate="$src/crates/sdk/felix-capi"
release="${CARGO_TARGET_DIR:-$src/target}/release"
root="libfelix-${tag}-${rid}"

case "$rid" in
  win-*)   shared=felix.dll; static=felix.lib; import=felix.dll.lib ;;
  osx-*)   shared=libfelix.dylib; static=libfelix.a; import="" ;;
  *)       shared=libfelix.so; static=libfelix.a; import="" ;;
esac

cd "$src"
# What a static link needs from the system differs per platform; rustc says.
# --color never, or CARGO_TERM_COLOR=always leaves an escape code in the list.
# Run before copying: it may relink the static library.
native="$("$repo/scripts/libfelix_cargo.sh" "$rid" rustc --color never --locked --release -p felix-capi --lib --crate-type staticlib -- --print native-static-libs 2>&1 \
  | sed -n 's/.*native-static-libs: //p' | tail -n 1)"
if [ -z "$native" ]; then
  echo "rustc did not report the static library's native dependencies" >&2
  exit 1
fi
case "$rid" in
  win-*)
    # MSVC takes library files, not -l flags.
    converted=""
    for lib in $native; do
      case "$lib" in
        -l*) lib="${lib#-l}.lib" ;;
        # The CRT that rustc names this way is the one /MD selects; cl would
        # ignore it as a compiler option anyway.
        /defaultlib:*) continue ;;
      esac
      converted="$converted $lib"
    done
    native="${converted# }" ;;
esac

stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/$root/lib" "$stage/$root/include"
cp "$release/$shared" "$release/$static" "$stage/$root/lib/"
case "$rid" in
  linux-*)
    "$repo/scripts/check_glibc.sh" "$stage/$root/lib/libfelix.so"
    # A build with --target leaves the bitcode of every crate in the static library,
    # and with the debug sections that is two thirds of it. Its symbols stay.
    objcopy --strip-debug -R .llvmbc -R .llvmcmd "$stage/$root/lib/libfelix.a" ;;
  osx-*)
    "$repo/scripts/check_macos_target.sh" "$rid" "$stage/$root/lib/$shared" "$stage/$root/lib/$static"
    # The linker records a dylib's install name in every program linked
    # against it; rustc leaves the build machine's absolute path there, so a
    # program would look for target/release/deps/libfelix.dylib and never use
    # its rpath. Changing the id invalidates the signature, so re-sign ad hoc.
    install_name_tool -id @rpath/libfelix.dylib "$stage/$root/lib/libfelix.dylib"
    codesign --force --sign - "$stage/$root/lib/libfelix.dylib"
    id="$(otool -D "$stage/$root/lib/libfelix.dylib" | sed -n 2p)"
    if [ "$id" != "@rpath/libfelix.dylib" ]; then
      echo "libfelix.dylib install name is $id, expected @rpath/libfelix.dylib" >&2
      exit 1
    fi ;;
esac
if [ -n "$import" ] && [ -f "$release/$import" ]; then
  cp "$release/$import" "$stage/$root/lib/"
fi
cp "$crate/include/felix.h" "$stage/$root/include/"
cp "$crate/LICENSE" "$stage/$root/"

case "$rid" in
  win-*)
    dyn_cmd="cl /MD -I include app.c lib\\felix.dll.lib"
    static_cmd="cl /MD -I include app.c lib\\felix.lib $native"
    run_note="Put lib\\felix.dll next to the program or on PATH when it runs. Build with /MD: the library uses the dynamic C runtime, and /MT fails to link." ;;
  *)
    dyn_cmd="cc -I include app.c -L lib -lfelix -Wl,-rpath,\"\$PWD/lib\""
    static_cmd="cc -I include app.c lib/$static $native"
    run_note="Set the rpath to wherever the shared library is installed." ;;
esac
cat >"$stage/$root/LINKING.txt" <<TXT
libfelix ${tag} for ${rid}

include/felix.h        the C header
lib/$shared
lib/$static
TXT
if [ -n "$import" ] && [ -f "$release/$import" ]; then echo "lib/$import" >>"$stage/$root/LINKING.txt"; fi
cat >>"$stage/$root/LINKING.txt" <<TXT

Shared (from this directory):
  $dyn_cmd
$run_note

Static (from this directory), with the system libraries this platform needs:
  $static_cmd
TXT

# Smoke check from the staged tree, as a user would build it.
smoke="$stage/smoke"
mkdir -p "$smoke"
cp "$repo/crates/sdk/felix-capi/tests/c/archive_smoke.c" "$stage/$root/app.c"
(
  cd "$stage/$root"
  case "$rid" in
    win-*)
      cl -nologo -MD -W3 -WX -I include app.c lib/felix.dll.lib -Fe"../smoke/shared.exe" -Fo"../smoke/shared.obj"
      cl -nologo -MD -W3 -WX -I include app.c lib/felix.lib $native -Fe"../smoke/static.exe" -Fo"../smoke/static.obj"
      PATH="$PWD/lib:$PATH" "../smoke/shared.exe"
      "../smoke/static.exe" ;;
    *)
      cc -std=c11 -pthread -Wall -Wextra -Werror -I include app.c -L lib -lfelix -Wl,-rpath,"$PWD/lib" -o ../smoke/shared
      # shellcheck disable=SC2086 # the native library list is meant to split
      cc -std=c11 -pthread -Wall -Wextra -Werror -I include app.c lib/"$static" $native -o ../smoke/static
      ../smoke/shared
      ../smoke/static ;;
  esac
)
rm "$stage/$root/app.c"

case "$rid" in
  win-*) archive="$root.zip";    ( cd "$stage" && 7z a -tzip -bso0 "$out/$archive" "$root" ) ;;
  *)     archive="$root.tar.gz"; tar -C "$stage" -czf "$out/$archive" "$root" ;;
esac
( cd "$out" && { sha256sum "$archive" 2>/dev/null || shasum -a 256 "$archive"; } >"$archive.sha256" )
echo "wrote $out/$archive"
