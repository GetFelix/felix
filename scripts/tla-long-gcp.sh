#!/usr/bin/env bash
# Runs the full FelixRaftPlacementStaleWipeRewind model check on one GCP VM.
# It needs about eight hours, past the six a hosted CI runner allows, so the
# release gate runs it here before each tag (docs/release-gate.md).
#
#   scripts/tla-long-gcp.sh start [commit]   create the VM and start TLC (default: HEAD)
#
# The org policy forbids external IPs and there is no NAT, so the VM cannot
# download anything. start copies the TLA+ tools jar and a Linux x64 Java 21
# JRE tarball from this machine: TLA_JAR (default target/tla/tla2tools-*.jar,
# fetched by scripts/check_tla.sh) and TLA_JRE (a Temurin 21 JRE .tar.gz,
# required).
#   scripts/tla-long-gcp.sh status           tail the log, show the distinct-state count
#   scripts/tla-long-gcp.sh fetch [dir]      copy the log (and any trace) back
#   scripts/tla-long-gcp.sh teardown         delete the VM and its disk
#
# The VM is standard (not spot) and carries a 12 h max run duration with
# termination action DELETE, so a forgotten VM deletes itself.
set -euo pipefail

cd "$(dirname "$0")/.."

NAME="${TLA_VM_NAME:-felix-tla-long}"
ZONE="${TLA_VM_ZONE:-us-central1-a}"
MACHINE="${TLA_VM_MACHINE:-c2d-standard-16}"
CONFIG="${TLA_CONFIG:-FelixRaftPlacementStaleWipeRewind}"
LABEL="felix=tla-long"

# IAP ssh drops now and then (exit 255), so retry.
vm() {
  local rc i
  for i in 1 2 3 4 5 6 7 8; do
    rc=0
    gcloud compute ssh "$NAME" --zone="$ZONE" --tunnel-through-iap --quiet --command "$1" || rc=$?
    [ "$rc" -ne 255 ] && return "$rc"
    sleep 15
  done
  return 255
}

scp_retry() {
  local rc i
  for i in 1 2 3 4 5 6 7 8; do
    rc=0
    gcloud compute scp --zone="$ZONE" --tunnel-through-iap --quiet "$@" || rc=$?
    [ "$rc" -ne 255 ] && return "$rc"
    sleep 15
  done
  return 255
}

cmd="${1:-}"
case "$cmd" in
  start)
    commit="$(git rev-parse "${2:-HEAD}")"
    echo "account: $(gcloud config get-value account 2>/dev/null), project: $(gcloud config get-value project 2>/dev/null)"
    if [ -n "$(gcloud compute instances list --filter="labels.felix=tla-long" --format='value(name)')" ]; then
      echo "a tla-long VM already exists; run teardown first" >&2
      exit 1
    fi
    jar="${TLA_JAR:-$(ls target/tla/tla2tools-*.jar 2>/dev/null | head -n 1)}"
    [ -f "${jar:-}" ] || { echo "no tla2tools jar; set TLA_JAR" >&2; exit 1; }
    [ -f "${TLA_JRE:-}" ] || { echo "set TLA_JRE to a Temurin 21 linux x64 JRE .tar.gz" >&2; exit 1; }
    gcloud compute instances create "$NAME" --zone="$ZONE" --machine-type="$MACHINE" \
      --provisioning-model=STANDARD --no-address --max-run-duration=12h --instance-termination-action=DELETE \
      --image-family=ubuntu-2404-lts-amd64 --image-project=ubuntu-os-cloud \
      --boot-disk-size=100GB --boot-disk-type=pd-ssd --labels=felix=tla-long
    tar="$(mktemp "${TMPDIR:-/tmp}/tla-long.XXXXXX")"
    git archive --format=tar.gz -o "$tar" "$commit" docs/formal scripts
    for _ in 1 2 3 4 5 6 7 8 9 10; do vm true && break; sleep 20; done
    scp_retry "$tar" "$jar" "$TLA_JRE" "$NAME:"
    jarname="$(basename "$jar")"; jrename="$(basename "$TLA_JRE")"
    rm -f "$tar"
    vm "set -e
      rm -rf jre felix && mkdir jre felix && tar xzf $jrename -C jre --strip-components=1
      tar xzf $(basename "$tar") -C felix
      mkdir -p felix/target/tla && mv $jarname felix/target/tla/
      cd felix && echo $commit > COMMIT
      setsid nohup env PATH=\$HOME/jre/bin:\$PATH TLC_WORKERS=\$(nproc) scripts/check_tla.sh $CONFIG > ~/tla-long.log 2>&1 < /dev/null &
      echo started"
    echo "started $CONFIG at $commit on $NAME; poll with: $0 status"
    ;;
  status)
    vm "tail -n 15 ~/tla-long.log; echo; pgrep -f tla2tools >/dev/null && echo 'TLC: running' || echo 'TLC: not running'; grep -a 'distinct states found' ~/tla-long.log | tail -n 1"
    ;;
  fetch)
    dir="${2:-.}"
    mkdir -p "$dir"
    scp_retry "$NAME:tla-long.log" "$dir/"
    ;;
  teardown)
    gcloud compute instances delete "$NAME" --zone="$ZONE" --delete-disks=all --quiet || true
    left="$(gcloud compute instances list --filter="labels.felix=tla-long" --format='value(name)')"
    if [ -n "$left" ]; then
      echo "still present: $left" >&2
      exit 1
    fi
    echo "no tla-long instances remain"
    ;;
  *)
    sed -n 2,13p "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
    ;;
esac
