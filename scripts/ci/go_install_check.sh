#!/usr/bin/env bash
# Installs the Go SDK the way its guide says, and checks what the guide promises:
#
#   scripts/ci/go_install_check.sh <version> [<proxy dir of go_release_modules.sh>]
#
# Without a proxy directory it installs the published version.
set -euo pipefail

version="$1"
repo="$(cd "$(dirname "$0")/../.." && pwd)"
sdk=github.com/GetFelix/felix/sdks/go
work="$(mktemp -d)"
trap 'chmod -R u+w "$work"; rm -rf "$work"' EXIT
native() { if command -v cygpath >/dev/null; then cygpath -m "$1"; else echo "$1"; fi; }
fail() { echo "::error::$*" >&2; exit 1; }

GOMODCACHE="$(native "$work")/mod"
export GOMODCACHE GOWORK=off GOFLAGS=
unset CGO_LDFLAGS
if [ -n "${2:-}" ]; then
  proxy="$(native "$(cd "$2" && pwd)")"
  export GOPROXY="file:///${proxy#/}" GOSUMDB=off
fi
own="$(go env GOOS)_$(go env GOARCH)"

mkdir "$work/app"
cp "$repo/sdks/go/smoke/main.go" "$work/app/"
cd "$work/app"
go mod init example.com/app
# Fetches the modules of every platform once, to write a go.sum that is good for all.
go get "$sdk@$version"
go mod tidy

echo "== a build elsewhere downloads only the library for $own"
GOMODCACHE="$(native "$work")/clean"
go build -o app.exe .
downloaded="$(cd "$work/clean/cache/download/github.com/!get!felix/felix-go-native" && ls ./*/@v/*.zip)"
[ "$downloaded" = "./$own/@v/$version.zip" ] || fail "go build downloaded $downloaded"

# On Windows the program loads felix.dll, which has to be beside it.
run() {
  if [ "$(go env GOOS)" = windows ]; then cp "$1/felix.dll" .; fi
  ./app.exe
}

echo "== it runs"
library="$(go list -f '{{.Dir}}' "github.com/GetFelix/felix-go-native/$own")"
if command -v cygpath >/dev/null; then library="$(cygpath -u "$library")"; fi
run "$library"
rm -f app.exe felix.dll

echo "== the SDK's own tests pass with that library"
PATH="$library:$PATH" go test -count=1 "$sdk"

echo "== it builds from a vendor directory with nothing else"
go mod vendor
for file in LICENSE THIRD_PARTY_NOTICES.txt COPYRIGHT-rust-library.html; do
  [ -s "vendor/github.com/GetFelix/felix-go-native/$own/$file" ] || fail "vendor has no $file"
done
GOPROXY=off GOMODCACHE="$(native "$work")/empty" go build -mod=vendor -o app.exe .
run "vendor/github.com/GetFelix/felix-go-native/$own"

echo "== a build that cannot work says what to do"
says() {
  local want="$1" out
  shift
  if out="$(env "$@" go build -mod=vendor -o other . 2>&1)"; then fail "a build with $* succeeded"; fi
  case "$out" in *"$want"*) ;; *) fail "a build with $* does not say '$want': $out" ;; esac
}
says "set CGO_ENABLED=1" CGO_ENABLED=0
says "#link-your-own-libfelix" CGO_ENABLED=1 GOOS=linux GOARCH=riscv64
echo "ok"
