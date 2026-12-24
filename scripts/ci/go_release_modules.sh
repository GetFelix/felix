#!/usr/bin/env bash
# Makes the Go modules of a release without publishing them:
#
#   scripts/ci/go_release_modules.sh <dir with the libfelix archives> <out dir of go_notices.sh> <out dir>
#
# Writes to <out dir>:
#   native.bundle  one commit on top of felix-go-native's main with the six modules,
#                  and the tag of each. Main itself never gets the libraries. They are
#                  only in the tags, about 40 MB for each release.
#   proxy/         the same modules and sdks/go as a module proxy (GOPROXY=file://...),
#                  made by Go from those tags, so that they can be tested as a user
#                  gets them.
#   go.sum         what Go says of their contents.
#
# NATIVE_REPO is where felix-go-native is read from.
set -euo pipefail

archives="$(cd "$1" && pwd)"
notices="$(cd "$2" && pwd)"
mkdir -p "$3"
out="$(cd "$3" && pwd)"
repo="$(cd "$(dirname "$0")/../.." && pwd)"
remote="${NATIVE_REPO:-https://github.com/GetFelix/felix-go-native}"
version="v$(sed -n 's/^const Version = "\(.*\)"$/\1/p' "$repo/sdks/go/internal/native/version.go")"
work="$(mktemp -d)"
trap 'chmod -R u+w "$work"; rm -rf "$work"' EXIT

as_felix() {
  git -c user.name=felix-release-bot -c user.email=felix-release-bot@users.noreply.github.com \
    -c commit.gpgsign=false -c tag.gpgsign=false -c core.hooksPath=/dev/null -c core.autocrlf=false "$@"
}

# Without the tags, which hold the libraries of every release.
git clone -q --no-tags --single-branch --branch main "$remote" "$work/native"
cd "$work/native"
platforms="darwin_amd64 darwin_arm64 linux_amd64 linux_arm64 windows_amd64 windows_arm64"
tags=()
for platform in $platforms; do tags+=("$platform/$version"); done
there="$(git ls-remote --tags --refs origin "${tags[@]/#/refs/tags/}" | cut -f 2)"
present="$(grep -c . <<<"$there" || true)"
for tag in $there; do git fetch -q --no-tags origin "$tag:$tag"; done
source="Built-From: GetFelix/felix@$(git -C "$repo" rev-parse HEAD)"
if [ "$present" = 6 ] && [ "$(git log -1 --format=%b "${tags[0]}")" = "$source" ]; then
  # An earlier run got as far as pushing them. A module's contents can never change
  # once somebody has fetched it, so those are the ones to go on with. Another build
  # of the same commit has other checksums.
  echo "::notice::felix-go-native has $version of this commit already: testing that"
elif [ "$present" = 0 ] || [ "$present" = 6 ]; then
  if [ "$present" = 6 ]; then
    # As in a dry run before the version is raised. go_release_publish.sh refuses it.
    echo "::warning::felix-go-native has $version of another commit: this cannot be published under that version"
    git tag -d "${tags[@]}" >/dev/null
  fi
  python3 -I "$repo/scripts/go_native_modules.py" "$archives" "$notices" .
  git add -f .
  as_felix commit -q -m "libfelix $version" -m "$source"
  for tag in "${tags[@]}"; do as_felix tag "$tag"; done
else
  echo "::error::felix-go-native has only $present of the six tags of $version" >&2
  exit 1
fi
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
