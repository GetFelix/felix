#!/usr/bin/env bash
# What session.sh and both campaigns do about money: one ledger of what was spent, a stop time
# that Azure holds, one campaign at a time, and a verified deallocate on every way out. Sourced,
# never run.
#
# The stop time is each VM's auto-shutdown schedule, which deallocates it. So it holds when this
# machine sleeps, crashes or is unplugged.

: "${MAX_SPEND:=45}"          # dollars, over every session in the ledger
: "${SPEND_RESERVE:=1}"       # dollars kept back for deallocating, and disks until teardown
: "${KEEP_HOURS:=1}"          # NO_DEALLOC=1 keeps the VMs this long, then Azure deallocates them
: "${RUNCMD_TIMEOUT:=900}"    # seconds a run-command call may take
: "${AZ_TIMEOUT:=600}"        # seconds any other az call may take
export RUNCMD_TIMEOUT AZ_TIMEOUT   # provider/azure.sh applies them, in child scripts too
# Outside every checkout, so that another worktree, or a deleted one, does not start from $0.
: "${FELIX_PERF_STATE:=${HOME}/.local/state/felix-perf}"
SPEND_LEDGER="${FELIX_PERF_STATE}/spend.log"
LEDGER_HEAD="felix-perf-ledger 1"
CAMPAIGN_LOCK="${FELIX_PERF_STATE}/campaign.lock"
DEADLINE=0
VMS_STARTED=0
BLOCK_PID=""
LOCK_HELD=0

declare -F plog >/dev/null || plog() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*"; }

# -------------------------------------------------------------- one at a time
# claim_campaign: session.sh and the campaigns share one budget, so only one of them runs. A
# lock left by a crash is not taken over: whoever removes it has looked at the VMs first.
claim_campaign() {
  mkdir -p "${FELIX_PERF_STATE}"
  if mkdir "${CAMPAIGN_LOCK}" 2>/dev/null; then
    echo "$$ ${SESSION} $(basename "$0")" > "${CAMPAIGN_LOCK}/owner"; LOCK_HELD=1
    return 0
  fi
  local owner; owner="$(cat "${CAMPAIGN_LOCK}/owner" 2>/dev/null)"
  if [ -n "${owner}" ] && kill -0 "${owner%% *}" 2>/dev/null; then
    echo "!! another campaign or session.sh is running (${owner}); they share one budget, so run one at a time" >&2
  else
    echo "!! ${CAMPAIGN_LOCK} was left by a run that died (${owner:-unknown}); check its VMs, then remove that directory" >&2
  fi
  return 1
}
release_campaign() {
  [ "${LOCK_HELD}" = 1 ] || return 0
  rm -f "${CAMPAIGN_LOCK}/owner"; rmdir "${CAMPAIGN_LOCK}"; LOCK_HELD=0
}

# -------------------------------------------------------------------- prices
# Dollars an hour, Azure retail list for centralus and westus3 (prices.azure.com, 2026-10-22).
vm_price() {
  case "$1" in
    Standard_L8as_v4) echo 0.677 ;;
    Standard_L4as_v4) echo 0.388 ;;
    Standard_D4as_v5) echo 0.194 ;;
    Standard_D2as_v5) echo 0.0972 ;;
    *) echo 1.0 ;;   # not listed: high on purpose
  esac
}
# idle_price <brokers> <generators> <broker data disk 0|1>: what bills while the VMs are
# deallocated, until teardown. Premium SSD P10 for a generator's OS disk and a broker's data
# disk, P4 for the other OS disks, and the public address.
idle_price() { awk -v b="$1" -v g="$2" -v d="$3" 'BEGIN { printf "%.3f", (g + b * d) * 0.027 + (b + 1) * 0.0072 + 0.005 }'; }

# -------------------------------------------------------------------- ledger
# <epoch> <session> <event> [value], after a header line:
#   start          VMs may be billing        rate, idle   dollars an hour, running and deallocated
#   until <epoch>  Azure stops them then     stop, gone   verified deallocated, verified deleted
# A lost ledger is not started again here, where it would read as $0.
spend_note() { [ -s "${SPEND_LEDGER}" ] && echo "$(date +%s) ${SESSION} $*" >> "${SPEND_LEDGER}"; }
# ledger_ok: a missing or damaged ledger is not an empty one.
ledger_ok() {
  [ -s "${SPEND_LEDGER}" ] || { echo "!! no spend ledger at ${SPEND_LEDGER}; restore it, or start a new budget with NEW_BUDGET=1 ./session.sh" >&2; return 1; }
  awk -v head="${LEDGER_HEAD}" '
    NR == 1 { if ($0 != head) bad = 1; next }
    $1 !~ /^[0-9]+$/ || $2 == "" || $3 !~ /^(start|rate|idle|until|stop|gone)$/ { bad = 1 }
    $3 ~ /^(rate|idle|until)$/ && $4 !~ /^[0-9.]+$/ { bad = 1 }
    END { exit bad }' "${SPEND_LEDGER}" || { echo "!! ${SPEND_LEDGER} is damaged; not guessing what was spent" >&2; return 1; }
}
new_ledger() {
  [ ! -e "${SPEND_LEDGER}" ] || { echo "!! NEW_BUDGET=1, but ${SPEND_LEDGER} exists; move it away first" >&2; return 1; }
  mkdir -p "${FELIX_PERF_STATE}"; echo "${LEDGER_HEAD}" > "${SPEND_LEDGER}"
}
# spend_by_session: "<session> <dollars> running|idle|gone" per line. A session without a rate
# counts at the dearer cluster price.
spend_by_session() {
  ledger_ok || return 1
  awk -v now="$(date +%s)" '
    function close_at(s, t) {
      if (!(s in open)) return
      if ((s in until) && until[s] < t) t = until[s]
      if (t > open[s]) secs[s] += t - open[s]
      delete open[s]
    }
    NR == 1 { next }
    !($2 in first) { first[$2] = $1; order[++n] = $2 }
    $3 == "start" { if (($2 in until) && until[$2] < $1) close_at($2, $1); if (!($2 in open)) { open[$2] = $1; delete until[$2] }; delete gone[$2] }
    $3 == "until" { until[$2] = $4 }
    $3 == "rate" { rate[$2] = $4 }
    $3 == "idle" { idle[$2] = $4 }
    $3 == "stop" { close_at($2, $1) }
    $3 == "gone" { close_at($2, $1); gone[$2] = $1 }
    END {
      for (i = 1; i <= n; i++) {
        s = order[i]
        state = (s in gone) ? "gone" : ((s in open) && !((s in until) && until[s] <= now)) ? "running" : "idle"
        close_at(s, now)
        end = (s in gone) ? gone[s] : now
        printf "%s %.2f %s\n", s, (secs[s] * ((s in rate) ? rate[s] : 2.04) + (end - first[s]) * ((s in idle) ? idle[s] : 0.15)) / 3600, state
      }
    }' "${SPEND_LEDGER}"
}
spent() { local t; t="$(spend_by_session)" || return 1; printf '%s\n' "${t}" | awk '{ t += $2 } END { printf "%.2f\n", t }'; }
# others_idle: dollars an hour that other sessions still cost, from their latest idle price.
others_idle() {
  spend_by_session | awk -v me="${SESSION}" '$1 != me && $3 != "gone" { print $1 }' | while read -r s; do
    awk -v s="${s}" '$2 == s && $3 == "idle" { v = $4 } END { print (v == "") ? 0.15 : v }' "${SPEND_LEDGER}"
  done | awk '{ t += $1 } END { printf "%.3f", t }'
}
# other_sessions_ok: say what the rest of the budget went on, and refuse while another session's
# VMs run.
other_sessions_ok() {
  local list s d st
  list="$(spend_by_session)" || return 1
  while read -r s d st; do
    [ -n "${s}" ] && [ "${s}" != "${SESSION}" ] || continue
    case "${st}" in
      running) echo "!! session ${s} is still running and spends the same budget (\$${d} so far); stop it first" >&2; return 1 ;;
      idle) plog "WARN session ${s} is deallocated but not torn down: \$${d} so far, and its disks and address still bill" ;;
      gone) plog "session ${s} is gone; it spent \$${d}" ;;
    esac
  done <<<"${list}"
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

# cloud_stop_at <epoch>: have Azure deallocate every VM then, and read back that it will. Its
# schedule is a time of day, so anything past 23 h is brought forward.
cloud_stop_at() {
  local at="$1" max
  max=$(( $(date +%s) + 82800 ))
  [ "${at}" -le "${max}" ] || at="${max}"
  # shellcheck disable=SC2046 # a list of names
  provider_set_stop "$(utc "${at}" %H%M)" $(vm_names) || return 1
  DEADLINE="${at}"
  spend_note start; spend_note until "${at}"
}

# seconds_left <hours> <VM dollars an hour> <idle dollars an hour>: the earlier of the hours and
# the money left. Fails under an hour: Azure may not honour a stop time that close.
seconds_left() {
  local secs used
  used="$(spent)" || return 1
  secs="$(awk -v h="$1" -v r="$2" -v i="$3" -v o="$(others_idle)" -v m="${MAX_SPEND}" -v k="${SPEND_RESERVE}" -v s="${used}" \
    'BEGIN { l = (m - s - k) / (r + i + o); if (l < h) h = l; printf "%d", h * 3600 }')"
  [ "${secs}" -ge 3600 ] || { echo "spend stop: \$${used} of \$${MAX_SPEND} is spent (${SPEND_LEDGER}); under an hour left"; return 1; }
  echo "${secs}"
}

# set_deadline <hours> <VM dollars an hour> <idle dollars an hour>: have Azure stop the VMs at the
# earlier of the hours and the money left. Call it before starting a VM.
set_deadline() {
  local secs used
  used="$(spent)" || { plog "FAIL no usable spend ledger at ${SPEND_LEDGER}"; return 1; }
  grep -q " ${SESSION} start" "${SPEND_LEDGER}" || { plog "FAIL ${SPEND_LEDGER} does not know session ${SESSION}; its cost so far is unknown"; return 1; }
  other_sessions_ok || { plog "FAIL another session is running on this budget"; return 1; }
  secs="$(seconds_left "$@")" || { plog "FAIL ${secs}"; return 1; }
  cloud_stop_at $(( $(date +%s) + secs )) || { plog "FAIL no confirmed auto-shutdown on every VM"; return 1; }
  spend_note rate "$2"; spend_note idle "$3"
  plog "stop: Azure deallocates the VMs at $(utc "${DEADLINE}" %H:%M) UTC; \$${used} of \$${MAX_SPEND} spent so far"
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

# whole_cost <tenths> <VM dollars an hour> <idle dollars an hour> <broker builds>: the dry run's
# last line. Provisioning is an estimate: 30 min, and 20 for each broker build on generator 0.
whole_cost() {
  local prov="${PROVISION_MIN:-$(( 30 + 20 * $4 ))}" used
  used="$(spent 2>/dev/null)" && used="\$${used} is in the ledger" || used="there is no ledger yet"
  awk -v x="$1" -v p="${prov}" -v r="$2" -v i="$3" -v m="${MAX_SPEND}" -v u="${used}" 'BEGIN {
    h = x / 600 + p / 60
    printf "with provisioning and builds (about %d min), disks and address: %.1f h, $%.1f; the campaign stops at $%s, and %s\n", p, h, h * (r + i), m, u }'
}
