#!/usr/bin/env bash
# What both campaigns do about money: a deadline that stops them and the VMs, a spend ledger,
# and a verified deallocate on every way out. Sourced, never run.
#
# The deadline is also set in Azure, as each VM's auto-shutdown time, which deallocates it. So
# it holds when this machine sleeps, crashes or is unplugged.

: "${MAX_SPEND:=45}"          # dollars, over every session in the ledger
: "${SPEND_RESERVE:=1}"       # dollars kept back for deallocating
: "${KEEP_HOURS:=1}"          # NO_DEALLOC=1 keeps the VMs this long, then Azure deallocates them
: "${RUNCMD_TIMEOUT:=900}"    # seconds a run-command call may take
: "${AZ_TIMEOUT:=600}"        # seconds any other az call may take
export RUNCMD_TIMEOUT AZ_TIMEOUT   # provider/azure.sh applies them, in child scripts too
_campaign_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# One line per event: <epoch> <session> start|rate|until|stop [value]. Start a new file for a
# new budget.
: "${SPEND_LEDGER:=${_campaign_dir}/sessions/logs/spend.log}"
DEADLINE=0
VMS_STARTED=0
BLOCK_PID=""

spend_note() { mkdir -p "$(dirname "${SPEND_LEDGER}")"; echo "$(date +%s) ${SESSION} $*" >> "${SPEND_LEDGER}"; }
# spent: dollars so far. A session without a rate counts at the dearer cluster price.
spent() {
  [ -s "${SPEND_LEDGER}" ] || { echo 0.00; return; }
  awk -v now="$(date +%s)" '
    function close_at(s, t) { if (s in open) { if ((s in until) && until[s] < t) t = until[s]; if (t > open[s]) secs[s] += t - open[s]; delete open[s] } }
    $3 == "start" { if ((($2 in until) && until[$2] < $1)) close_at($2, $1); if (!($2 in open)) { open[$2] = $1; delete until[$2] } }
    $3 == "until" { until[$2] = $4 }
    $3 == "rate" { rate[$2] = $4 }
    $3 == "stop" { close_at($2, $1) }
    END {
      for (s in rate) close_at(s, now)
      for (s in open) secs[s] += now - open[s]
      for (s in secs) t += secs[s] / 3600 * ((s in rate) ? rate[s] : 2.04)
      printf "%.2f\n", t
    }' "${SPEND_LEDGER}"
}

vm_names() {
  local n i
  n="$(printf '%s' "${BROKER_IPS}" | tr ',' '\n' | grep -c .)"
  # shellcheck disable=SC2086 # LOADGENS is a list of names
  { for ((i = 0; i < n; i++)); do echo "felixperf-broker-${i}"; done
    echo felixperf-controlplane; printf '%s\n' ${LOADGENS}; } | sort -u
}
# utc <epoch> <format>: BSD and GNU date.
utc() { date -u -r "$1" "+$2" 2>/dev/null || date -u -d "@$1" "+$2"; }

# cloud_stop_at <epoch>: have Azure deallocate every VM then. Its schedule is a time of day, so
# anything past 23 h is brought forward.
cloud_stop_at() {
  local at="$1" vm max
  max=$(( $(date +%s) + 82800 ))
  [ "${at}" -le "${max}" ] || at="${max}"
  for vm in $(vm_names); do
    az vm auto-shutdown -g "${GROUP}" -n "${vm}" --time "$(utc "${at}" %H%M)" -o none \
      || az vm auto-shutdown -g "${GROUP}" -n "${vm}" --time "$(utc "${at}" %H%M)" -o none || return 1
  done
  DEADLINE="${at}"
  spend_note start; spend_note until "${at}"
}

# set_deadline <hours> <dollars an hour>: the earlier of the hours and the money left. Call it
# before starting a VM. Refuses under an hour: Azure may not honour a time that close.
set_deadline() {
  local secs
  secs="$(awk -v h="$1" -v r="$2" -v m="${MAX_SPEND}" -v k="${SPEND_RESERVE}" -v s="$(spent)" \
    'BEGIN { l = (m - s - k) / r; if (l < h) h = l; printf "%d", h * 3600 }')"
  [ "${secs}" -ge 3600 ] || { plog "FAIL spend stop: \$$(spent) of \$${MAX_SPEND} is spent (${SPEND_LEDGER}); under an hour left"; return 1; }
  cloud_stop_at $(( $(date +%s) + secs )) || { plog "FAIL could not set the auto-shutdown time on every VM"; return 1; }
  spend_note rate "$2"
  plog "stop: Azure deallocates the VMs at $(utc "${DEADLINE}" %H:%M) UTC; \$$(spent) of \$${MAX_SPEND} spent so far"
}

# stop_if_over <tenths of minutes> <what>: end the campaign, which deallocates, when the next
# piece of work would run into the deadline.
stop_if_over() {
  [ $(( $(date +%s) + $1 * 6 + 300 )) -gt "${DEADLINE}" ] || return 0
  die "spend stop: $2 would run past $(utc "${DEADLINE}" %H:%M) UTC (\$$(spent) of \$${MAX_SPEND} spent)"
}

# dealloc: by the inventory's VM names, never from a listing that can fail. Done only when a
# listing succeeds and shows every one of them deallocated.
dealloc() {
  local try left listing names vm
  names="$(vm_names)"
  for try in 1 2 3 4; do
    # shellcheck disable=SC2046 # a list of ids
    az vm deallocate --ids $(for vm in ${names}; do az vm show -g "${GROUP}" -n "${vm}" --query id -o tsv; done) -o none || plog "WARN deallocate call failed (attempt ${try})"
    if listing="$(az vm list -g "${GROUP}" -d --query '[].[name,powerState]' -o tsv 2>/dev/null)" && [ -n "${listing}" ]; then
      left=""
      for vm in ${names}; do
        printf '%s\n' "${listing}" | grep -q "^${vm}[[:space:]]VM deallocated$" || left="${left} ${vm}"
      done
      if [ -z "${left}" ]; then
        spend_note stop
        plog "${GROUP} deallocated (verified: $(echo "${names}" | wc -l | tr -d ' ') VMs); \$$(spent) of \$${MAX_SPEND} spent"
        return 0
      fi
      plog "WARN deallocate attempt ${try}: not deallocated:${left}"
    else
      plog "WARN deallocate attempt ${try}: could not list the VMs; not verified"
    fi
    sleep $((try * 30))
  done
  plog "FAIL deallocate: ${GROUP} NOT VERIFIED DEALLOCATED (${names//$'\n'/ }); check and stop it by hand NOW$([ "${DEADLINE}" = 0 ] || echo "; Azure should stop it at $(utc "${DEADLINE}" %H:%M) UTC")"
  return 1
}

# stop_tree <pid>: a child of this campaign and everything it started.
stop_tree() { local c; for c in $(pgrep -P "$1"); do stop_tree "${c}"; done; kill "$1" 2>/dev/null; }

# release_vms <exit status>: the last step of the EXIT trap. VMs stay up only after a clean run
# that asked for it, and only once Azure holds the time to stop them.
release_vms() {
  [ -z "${BLOCK_PID}" ] || stop_tree "${BLOCK_PID}"
  [ "${VMS_STARTED}" = 1 ] || return "$1"
  if [ "${NO_DEALLOC:-0}" = 1 ] && [ "$1" = 0 ] && keep_vms; then return 0; fi
  dealloc || return 1
  return "$1"
}
keep_vms() {
  local at=$(( $(date +%s) + KEEP_HOURS * 3600 ))
  [ "${KEEP_HOURS}" -ge 1 ] || return 1
  [ "${at}" -le "${DEADLINE}" ] || at="${DEADLINE}"
  [ $(( at - $(date +%s) )) -ge 3000 ] || return 1
  cloud_stop_at "${at}" || return 1
  plog "NO_DEALLOC=1: ${GROUP} stays up and billing until $(utc "${at}" %H:%M) UTC, when Azure deallocates it"
}

# run_child <cmd>...: a long child in the background, so a signal is handled at once and not
# when the child ends.
run_child() {
  local rc
  "$@" & BLOCK_PID=$!
  wait "${BLOCK_PID}"; rc=$?
  BLOCK_PID=""
  return "${rc}"
}

# whole_cost <tenths> <dollars an hour> <broker builds>: the dry run's last line. Provisioning
# is an estimate: 30 min, and 20 for each broker build on generator 0.
whole_cost() {
  local prov=$(( 30 + 20 * $3 ))
  printf 'with provisioning and builds (about %d min): %s h, $%s; the campaign stops at $%s, and $%s is in the ledger\n' "${prov}" \
    "$(awk -v x="$1" -v p="${prov}" 'BEGIN { printf "%.1f", x / 600 + p / 60 }')" \
    "$(awk -v x="$1" -v p="${prov}" -v r="$2" 'BEGIN { printf "%.1f", (x / 600 + p / 60) * r }')" "${MAX_SPEND}" "$(spent)"
}
