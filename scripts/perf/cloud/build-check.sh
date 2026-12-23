#!/usr/bin/env bash
# What session.sh and both campaigns ask of a build before anything is provisioned. Sourced, never
# run. It only reads this checkout.

# spreads_or_refuse <sha>...: fail for a build from 0.8 on without #4080. Its client sends
# everything to one of a broker's listeners, so the run would measure one core of the broker.
# The changelog names the fix (its issue is #4078), however it was merged.
spreads_or_refuse() {
  local here sha version
  here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  for sha in "$@"; do
    version="$(git -C "${here}" show "${sha}:Cargo.toml" 2>/dev/null | sed -n 's/^version = "\([0-9]*\.[0-9]*\).*/\1/p' | head -1 || true)"
    if [ -z "${version}" ]; then
      echo "!! ${sha} is not in this checkout, so nothing says whether it has #4080; git fetch it first" >&2; return 1
    fi
    if awk -v v="${version}" 'BEGIN { split(v, p, "."); exit !(p[1] == 0 && p[2] < 8) }'; then continue; fi
    git -C "${here}" grep -q -e '#4078' -e '#4080' "${sha}" -- ':/CHANGELOG.md' ':/changelog.d' && continue
    echo "!! ${sha} is a ${version} build without #4080: its client uses one of a broker's listeners. Measure a build that has it" >&2
    return 1
  done
}
