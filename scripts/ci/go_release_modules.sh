#!/usr/bin/env bash
# Makes the Go modules of a release without publishing them:
#
#   scripts/ci/go_release_modules.sh <dir with the libfelix archives> <out dir>
#
# Writes to <out dir>:
#   native.bundle  one commit on top of felix-go-native's main with the six modules,
#                  and the tag of each. Main itself never gets the libraries, so a
#                  clone of it stays small and a release is only its tags.
#   proxy/         the same modules and sdks/go as a module proxy (GOPROXY=file://...),
#                  made by Go from those tags, so that they can be tested as a user
#                  gets them.
#   go.sum         what Go says of their contents.
#
# NATIVE_REPO is where felix-go-native is read from.
set -euo pipefail

archives="$(cd "$1" && pwd)"
mkdir -p "$2"
out="$(cd "$2" && pwd)"
repo="$(cd "$(dirname "$0")/../.." && pwd)"
remote="${NATIVE_REPO:-https://github.com/GetFelix/felix-go-native}"
version="v$(sed -n 's/^const Version = "\(.*\)"$/\1/p' "$repo/sdks/go/internal/native/version.go")"
work="$(mktemp -d)"
trap 'chmod -R u+w "$work"; rm -rf "$work"' EXIT

as_felix() {
  git -c user.name=felix-release-bot -c user.email=felix-release-bot@users.noreply.github.com \
    -c commit.gpgsign=false -c tag.gpgsign=false -c core.hooksPath=/dev/null -c core.autocrlf=false "$@"
}

git clone -q "$remote" "$work/native"
cd "$work/native"
platforms="darwin_amd64 darwin_arm64 linux_amd64 linux_arm64 windows_amd64 windows_arm64"
tags=()
for platform in $platforms; do tags+=("$platform/$version"); done
present="$(git tag -l "${tags[@]}" | wc -l | tr -d ' ')"
case "$present" in
  0)
    python3 -I "$repo/scripts/go_native_modules.py" "$archives" .
    git add -f .
    as_felix commit -q -m "libfelix $version"
    for tag in "${tags[@]}"; do as_felix tag "$tag"; done ;;
  6)
    # An earlier run got as far as pushing them. A module's contents can never
    # change once somebody has fetched it, so those are the ones to go on with.
    echo "::notice::felix-go-native has $version already: testing that" ;;
  *)
    echo "::error::felix-go-native has only $present of the six tags of $version" >&2
    exit 1 ;;
esac
if [ "$(for tag in "${tags[@]}"; do git rev-parse "$tag^{commit}"; done | sort -u | wc -l | tr -d ' ')" != 1 ]; then
  echo "::error::the tags of $version are not on one commit" >&2
  exit 1
fi
git bundle create -q "$out/native.bundle" "${tags[@]}"

# sdks/go as its tag will hold it.
mkdir "$work/felix"
git -C "$repo" archive HEAD LICENSE sdks/go | tar -x -C "$work/felix"
cd "$work/felix"
git init -q
git add -f .
as_felix commit -q -m sdk
as_felix tag "sdks/go/$version"

export GIT_CONFIG_COUNT=2
export GIT_CONFIG_KEY_0="url.file://$work/native.insteadOf" GIT_CONFIG_VALUE_0=https://github.com/GetFelix/felix-go-native
export GIT_CONFIG_KEY_1="url.file://$work/felix.insteadOf" GIT_CONFIG_VALUE_1=https://github.com/GetFelix/felix
export GOMODCACHE="$work/mod" GOPROXY=direct GOSUMDB=off GOWORK=off GOFLAGS=
cd "$work"
modules=("github.com/GetFelix/felix/sdks/go@$version")
for platform in $platforms; do modules+=("github.com/GetFelix/felix-go-native/$platform@$version"); done
go mod download -json "${modules[@]}" |
  python3 -I -c 'import json, sys
text, at, read = sys.stdin.read(), 0, json.JSONDecoder()
while text[at:].strip():
    at += len(text[at:]) - len(text[at:].lstrip())
    m, at = read.raw_decode(text, at)
    if m.get("Error"): sys.exit(m["Path"] + ": " + m["Error"])
    print(m["Path"], m["Version"], m["Sum"])
    print(m["Path"], m["Version"] + "/go.mod", m["GoModSum"])' >"$out/go.sum"
rm -rf "$out/proxy"
cp -R "$work/mod/cache/download" "$out/proxy"
rm -rf "$out/proxy/sumdb"
chmod -R u+w "$out/proxy"
find "$out/proxy" -name '*.lock' -delete
cat "$out/go.sum"
du -sh "$out/native.bundle" "$out/proxy"
