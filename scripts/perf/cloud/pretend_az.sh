#!/usr/bin/env bash
# The az of the tests: one resource group kept as files in $STATE. It logs what would change
# something, and breaks on request.
#   $STATE/group      the group's tag; no file, no group      $STATE/vms    one VM name a line
#   $STATE/stop/<vm>  the shutdown time Azure holds           $STATE/az     the log
arg() { local k="$1"; shift; while [ $# -gt 0 ]; do [ "$1" != "$k" ] || { echo "$2"; return; }; shift; done; }
case "$1 $2 ${3:-}" in
  "group create"*|"group delete"*|"vm deallocate"*|"vm start"*|"vm auto-shutdown"*|"deployment group create") echo "az $*" >> "$STATE/az" ;;
esac
case "$1 $2 ${3:-}" in
  "group exists"*) [ -z "${GROUP_QUERY_FAILS:-}" ] || exit 1; if [ -e "$STATE/group" ]; then echo true; else echo false; fi ;;
  "group create"*) for a in "$@"; do case "$a" in felix-perf-id=*) echo "${a#*=}" > "$STATE/group" ;; esac; done ;;
  "group show"*) cat "$STATE/group" ;;
  "group delete"*) [ -n "${DELETE_IGNORED:-}" ] || rm -rf "$STATE/group" "$STATE/vms" "$STATE/stop" ;;
  "deployment group create")
    cp "$SPEND" "$STATE/ledger-at-deployment" 2>/dev/null
    at="$(printf '%s\n' "$@" | sed -n 's/^shutdownTime=//p')"
    for v in broker-0 broker-1 broker-2 controlplane loadgen loadgen-2; do
      echo "felixperf-$v" >> "$STATE/vms"
      [ "${DEPLOY:-}:$v" != "fails:controlplane" ] || exit 1
      [ "${DEPLOY:-}:$v" != "hangs:controlplane" ] || { touch "$STATE/deploying"; sleep 300; }
      [ "${NO_SCHEDULE_ON:-}" = "$v" ] || echo "$at" > "$STATE/stop/felixperf-$v"
    done
    echo '{"loadgenPublicIp":{"value":"1.1.1.1"},"loadgenPrivateIp":{"value":"10.0.0.8"},"controlPlaneIp":{"value":"10.0.0.9"},"brokerIps":{"value":["10.0.0.1","10.0.0.2","10.0.0.3"]},"loadgenNames":{"value":["felixperf-loadgen","felixperf-loadgen-2"]}}' ;;
  "vm list"*)
    [ -z "${LIST_FAILS:-}" ] || exit 1
    case "$*" in
      *"powerState!="*) [ -e "$SETUP_OK" ] || echo felixperf-broker-0 ;;
      *"[name,powerState]"*) sed "s/\$/	VM ${POWER:-deallocated}/" "$STATE/vms" ;;
      *"[].name"*) cat "$STATE/vms" ;;
      *"[].id"*) sed 's/^/id-/' "$STATE/vms" ;;
    esac ;;
  "vm auto-shutdown"*) [ -z "${NO_SCHEDULE:-}" ] || exit 1; arg --time "$@" > "$STATE/stop/$(arg -n "$@")" ;;
  "resource show"*)
    n="$(arg -n "$@")"; n="${n#shutdown-computevm-}"
    [ "${LOST_SCHEDULE:-}" != "$n" ] || exit 1
    [ ! -e "$STATE/stop/$n" ] || echo "Enabled $(cat "$STATE/stop/$n") UTC" ;;
  "vm run-command"*) [ -z "${PROVISION_FAILS:-}" ] || exec echo "__STATE_BEGIN__failed__STATE_END__ __RUNOK__"; echo "__STATE_BEGIN__done__STATE_END__ x ok 1 __RUNOK__" ;;
esac
