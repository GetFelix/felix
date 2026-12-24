#!/usr/bin/env bash
# Pushes the tags that go_release_modules.sh made to felix-go-native, and checks that
# what Go now gets from there is what was tested:
#
#   scripts/ci/go_release_publish.sh <out dir of go_release_modules.sh> <version>
#
# The caller tags sdks/go afterwards. Until then no version of the SDK names these
# modules, so a failure here leaves nothing that a user can install by half. Run again,
# it goes on from where it stopped.
#
# GIT_AUTH_HEADER, if set, is the HTTP header that lets git push to GitHub.
# NATIVE_REPO is where felix-go-native is.
set -euo pipefail

made="$(cd "$1" && pwd)"
version="$2"
remote="${NATIVE_REPO:-https://github.com/GetFelix/felix-go-native}"
work="$(mktemp -d)"
trap 'chmod -R u+w "$work"; rm -rf "$work"' EXIT

git clone -q --no-tags --single-branch --branch main "$remote" "$work/native"
cd "$work/native"
git bundle verify -q "$made/native.bundle" 2>/dev/null
tags="$(git bundle list-heads "$made/native.bundle" | awk '{print $2}')"
if [ "$(grep -c "/$version\$" <<<"$tags")" != 6 ] || [ "$(wc -l <<<"$tags")" -ne 6 ]; then
  echo "::error::the bundle does not hold the six tags of $version: $tags" >&2
  exit 1
fi
refspecs=()
for tag in $tags; do refspecs+=("$tag:$tag"); done
# git does not move a tag that is there already.
if ! git fetch -q "$made/native.bundle" "${refspecs[@]}"; then
  echo "::error::felix-go-native has $version already, from another build. If that was of the same commit, run the whole release again: it goes on with those. If not, the version is taken: release a new one" >&2
  exit 1
fi
# All six or none. None of them can be moved, since a push without + does not move a tag.
(
  if [ -n "${GIT_AUTH_HEADER:-}" ]; then
    export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=http.https://github.com/.extraheader GIT_CONFIG_VALUE_0="$GIT_AUTH_HEADER"
  fi
  git push --atomic origin "${refspecs[@]}"
)
unset GIT_AUTH_HEADER

echo "== Go gets what was tested"
mkdir "$work/check"
cd "$work/check"
export GOMODCACHE="$work/mod" GOPROXY=direct GONOSUMDB='github.com/GetFelix/*' GOWORK=off GOFLAGS=
go mod init check
cp "$made/go.sum" go.sum
modules=()
for tag in $tags; do modules+=("github.com/GetFelix/felix-go-native/${tag#refs/tags/}"); done
go mod download "${modules[@]/%\/$version/@$version}"
echo "felix-go-native has $version"
