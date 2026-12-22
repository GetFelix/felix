#!/usr/bin/env bash
# End the session: delete everything it created (Azure: the resource group;
# GCP: every resource labelled for it, then the network). On Azure it refuses a
# group without this session's tag, and waits until it is gone. The last line of
# every run -- nothing in a session is meant to survive it. DRY_RUN=1 prints
# the commands instead.
set -euo pipefail
: "${SESSION:?SESSION=<name>}"
here="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=lib.sh
source "${here}/lib.sh"
export GROUP="felix-perf-${SESSION}"
if [ "${CLOUD}" = azure ]; then
  # shellcheck source=campaign-lib.sh
  source "${here}/campaign-lib.sh"
fi
provider_check
provider_teardown
if [ "${CLOUD}" = azure ] && [ "${DRY_RUN:-0}" != 1 ]; then
  if ledger_ok; then spend_note gone; fi
fi
