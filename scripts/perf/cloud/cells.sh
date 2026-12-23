#!/usr/bin/env bash
# Shared by the session drivers (session-a/b/c.sh, sweep.sh): configure the
# brokers, run one measured cell, record everything a row needs to be
# attributable. Sourced, never run.
#
# A cell is one felix-loadgen invocation, on one or more generators at once,
# bracketed by broker snapshots. Its directory under $OUT/cells/<name>/ holds:
#   meta.env                 the cell's arguments, build label and overrides
#   <broker>.before.txt      counters + running binary sha/ref + full FELIX_* env
#   <broker>.after.txt       counters + 1 Hz sampler summary (CPU, append MB/s)
#   <broker>.series.tsv      the sampler's raw 1 Hz counters (bytes, UDP, CPU ticks)
#   <loadgen>.run.txt        the instrument's output (LOADGEN_JSON, then
#                            gen.start/gen.end wall clock around the run)
#   <loadgen>.after.txt      generator CPU summary
#   <broker>.profile.txt     with profiling on: per-thread CPU, perf heads
#   <broker>.folded.gz       with profiling on: collapsed stacks
# summarize.py turns the directories into cells.csv and summary.md.
#
# Knobs, all environment:
#   TRIALS=3                 trials per cell (suffix -t1..-tN)
#   RESUME=1                 skip cells whose directory is marked done
#   WIPE_DURABLE=1           wipe /data/felix and drop caches before durable cells
#                            (replicated sessions: 0, a whole-cluster wipe under a
#                            live control plane leaves publishes timing out on quorum)
#   DURABLE_PREP=<function>  run after configure and before each durable cell; a
#                            failure skips the cell (run-ab.sh recreates the stream)
#   EXTRA_BROKER_ENV="K=V …" applied on top of every configuration
#   EXTRA_LOADGEN_ENV="K=V …" exported on every generator for every cell
#   RUN_TAG=<tag>            inserted into every cell name (before -tN), so a
#                            re-run with different EXTRA_* lands beside the first
#   PROFILE=1 | PROFILE_CELLS=<regex>  perf + pidstat + folded stacks per cell
#   PROFILE_SECS=40          how long a profile records
#   PROFILE_LEAD_SECS=10     ingest cells: start recording this long after the
#                            shared start, inside the publishing window
#   SETTLE_SECS=8            pause after brokers report ready
#   ALLOW_RESTART=1          keep a cell in which a broker restarts (failover)
#   EXPECT_BUILD=<sha>       a cell is invalid unless the brokers and control plane run it
#   CELL_CLIENT_MODE=<mode>  ingest cells: plain (each publisher its own pooled client) or cluster
#                            (one client per generator). Unset: cluster when the loadgen has it.
#   LISTENER_REPORT_ONLY="<arm> ..." | all  these arms' cells stand when one listener takes most of
#                            the load; the summary says so
#   STALL_WATCH=1            also record blocked threads and disks (remote/stall-watch.py), in
#                            <broker>.stall.jsonl.gz; a cell without it is invalid
#   START_DELAY_SECS=45      ingest cells: every generator starts publishing this
#                            long after the cell launches, at the same instant

here="${here:-$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)}"
# shellcheck source=lib.sh
source "${here}/lib.sh"

: "${SESSION:?SESSION=<name>}"
# shellcheck disable=SC1090
source "${here}/sessions/${SESSION}.env"
export GROUP

: "${TRIALS:=3}"
: "${RESUME:=1}"
: "${WIPE_DURABLE:=1}"
: "${EXTRA_BROKER_ENV:=}"
: "${EXTRA_LOADGEN_ENV:=}"
: "${PROFILE:=0}"
: "${PROFILE_CELLS:=}"
: "${PROFILE_SECS:=40}"
: "${PROFILE_LEAD_SECS:=10}"
: "${SETTLE_SECS:=8}"
: "${START_DELAY_SECS:=45}"
: "${OUT:=${here}/sessions/${SESSION}-results}"
mkdir -p "${OUT}/cells" "${OUT}/system"

IFS=',' read -ra BROKER_IP_LIST <<<"${BROKER_IPS}"
BROKER_VMS=()
for i in "${!BROKER_IP_LIST[@]}"; do BROKER_VMS+=("$(broker_vm "${i}")"); done
read -ra LOADGEN_VMS <<<"${LOADGENS}"
# The dialled address only; the client learns the other listener ports from
# AuthOk and spreads its connections across them.
BROKER_ADDRS="$(printf '%s:5000,' "${BROKER_IP_LIST[@]}")"; BROKER_ADDRS="${BROKER_ADDRS%,}"
TOKEN_FILE=/home/felix/felix-session/token
CLIENT_REFRESH_FILE=/home/felix/felix-session/refresh
CLIENT_REFRESH_STAMP="${OUT}/system/client-token.refreshed"
FAILED_CELLS=""

CURRENT_REF=""
CURRENT_OVERRIDES=""
# What was last asked for, kept even when applying it failed, so a wipe can
# re-apply it.
CONFIG_LABEL=""
CONFIG_ARGS=()

log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*"; }

# configure <label> [KEY=VALUE...]: put every broker on build <label> with
# the base knobs plus these (plus EXTRA_BROKER_ENV), restart, and wait until
# each reports /ready. A no-op when nothing changed, unless wipe is set.
# Set CONFIG_WIPE=1 to also wipe storage (used by cells on durable streams).
configure() {
  local label="$1" desired wipe_cmd="" rc=0
  shift
  CONFIG_LABEL="${label}"; CONFIG_ARGS=("$@")
  # shellcheck disable=SC2086 # EXTRA_BROKER_ENV is a list of words
  desired="$(merge_env "$(base_overrides)" "$@" ${EXTRA_BROKER_ENV})"
  if [ "${label}" = "${CURRENT_REF}" ] && [ "${desired}" = "${CURRENT_OVERRIDES}" ] \
      && [ "${CONFIG_WIPE:-0}" != 1 ]; then
    return 0
  fi
  [ "${CONFIG_WIPE:-0}" = 1 ] && wipe_cmd="felix-agent wipe"
  log "configure ${label}: $(printf '%s' "${desired}" | tr '\n' ' ')${wipe_cmd:+ (wipe)}"
  par_on "${OUT}/system/configure" last "felix-agent activate broker '${label}'
felix-agent env-replace <<'OVR'
${desired}
OVR
${wipe_cmd}
felix-agent restart" "${BROKER_VMS[@]}" || rc=1
  if [ "${rc}" = 0 ] && wait_ready; then
    CURRENT_REF="${label}"; CURRENT_OVERRIDES="${desired}"
    sleep "${SETTLE_SECS}"
    return 0
  fi
  echo "!! configure ${label} failed; see ${OUT}/system/configure/" >&2
  CURRENT_REF=""; CURRENT_OVERRIDES=""
  return 1
}

# stage <label> [KEY=VALUE...]: record a configuration without applying it.
# The next cell applies it; a durable cell applies it together with its wipe,
# which saves the restart configure-then-wipe would cost.
stage() {
  CONFIG_LABEL="$1"; shift
  CONFIG_ARGS=("$@")
}

# wait_ready: every broker's /ready, polled from inside the VNet. Durable
# brokers stay unready until the control plane has seeded their streams.
wait_ready() {
  local out
  out="$(agent_on "${LOADGEN_VMS[0]}" "felix-agent ready-wait ${READY_TIMEOUT:-180} ${BROKER_IP_LIST[*]}" 2>&1)" || {
    printf '%s\n' "${out}" | grep -E 'ready=' >&2 || printf '%s\n' "${out}" | tail -5 >&2
    return 1
  }
}

# distribute_token: the seed leaves the client token on generator 0 only.
distribute_token() {
  local b64 lg
  [ "${#LOADGEN_VMS[@]}" -gt 1 ] || return 0
  b64="$(run_on_str "${LOADGEN_VMS[0]}" "base64 -w0 < ${TOKEN_FILE}; echo; echo __RUNOK__" 2>/dev/null \
    | grep -E '^[A-Za-z0-9+/=]{200,}$' | head -1 || true)"
  [ -n "${b64}" ] || { echo "!! could not read the client token from ${LOADGEN_VMS[0]}" >&2; return 1; }
  for lg in "${LOADGEN_VMS[@]:1}"; do
    run_on_str "${lg}" "mkdir -p /home/felix/felix-session
printf '%s' '${b64}' | base64 -d > ${TOKEN_FILE}
chown -R felix:felix /home/felix/felix-session
chmod 600 ${TOKEN_FILE}
test -s ${TOKEN_FILE}
echo __RUNOK__" >/dev/null || { echo "!! token copy to ${lg} failed" >&2; return 1; }
  done
}

# refresh_client_token: renew the client token on generator 0 through the
# control plane's refresh endpoint, then copy it to the others. Refresh tokens
# rotate and a reused one revokes the chain, so generator 0 holds the only copy
# and this is the only place it is spent.
refresh_client_token() {
  local out
  out="$(agent_on "${LOADGEN_VMS[0]}" "felix-agent token-refresh 'http://${CONTROLPLANE_IP}:8080' ${TOKEN_FILE} ${CLIENT_REFRESH_FILE}" 2>&1)" || {
    printf '%s\n' "${out}" | grep -E '^!!' >&2 || printf '%s\n' "${out}" | tail -3 >&2
    return 1
  }
  case "${out}" in
    *token.norefresh*) log "no client refresh token (seeded before refresh existed); keeping the current one" ;;
    *) log "client token refreshed" ;;
  esac
  date +%s > "${CLIENT_REFRESH_STAMP}"
  distribute_token
}

# Tracked locally so a cell costs no run-command to find out. Six hours leaves
# two of the eight-hour access token for the cell that follows.
client_token_due() {
  local last
  last="$(cat "${CLIENT_REFRESH_STAMP}" 2>/dev/null || echo 0)"
  [ $(( $(date +%s) - last )) -ge 21600 ]
}

# record_session <driver>: session.json plus per-VM system facts, RTT and
# builds. Run once at the start of a driver.
record_session() {
  local driver="$1" vm rtt_out
  log "recording system facts"
  par_on "${OUT}/system" sysinfo "felix-agent sysinfo" \
    "${BROKER_VMS[@]}" "${LOADGEN_VMS[@]}" "$(cp_vm)" || true
  rtt_out="$(run_on_str "${LOADGEN_VMS[0]}" "for ip in ${BROKER_IP_LIST[*]}; do
  rtt=\$(ping -qc 20 \"\$ip\" | awk -F/ 'END { print \$5 }')
  printf '__RTT_BEGIN__%s=%s__RTT_END__\n' \"\$ip\" \"\${rtt:-null}\"
done
echo __RUNOK__" 2>/dev/null || true)"
  printf '%s\n' "${rtt_out}" | sed -n 's/.*__RTT_BEGIN__\(.*\)__RTT_END__.*/\1/p' > "${OUT}/system/rtt.txt"
  if [ -n "${ARTIFACT_BASE:-}" ]; then
    run_on_str "${LOADGEN_VMS[0]}" 'cat /srv/felix/BUILD_STATUS; echo __RUNOK__' 2>/dev/null \
      | grep -E ' (ok|failed) ' > "${OUT}/system/builds.txt" || true
  fi
  SESSION_DRIVER="${driver}" OUT="${OUT}" python3 - <<'PY'
import json, os, pathlib, datetime
out = pathlib.Path(os.environ["OUT"])
keys = ["SESSION", "TIER", "LOCATION", "RELEASE_TAG", "RELEASE_URL", "LOADGEN_SPEC", "BROKER_SPECS",
        "FP_SPECS", "BROKER_LABELS", "ACTIVE_REF", "BROKER_VM_SIZE", "LOADGEN_VM_SIZE", "LOADGEN0_VM_SIZE",
        "USE_LOCAL_NVME", "BROKER_DATA_DISK_GIB", "BROKER_LISTENERS", "SHARDS", "REPLICATION_FACTOR",
        "LOADGENS", "BROKER_IPS", "CLOUD", "GCP_ZONE", "GCP_ZONE_ATTEMPTS", "PROVISIONING", "MAX_RUN_HOURS", "PLACEMENT",
        "BROKER_LOCAL_SSDS"]
doc = {k.lower(): os.environ.get(k, "") for k in keys}
doc["driver"] = os.environ["SESSION_DRIVER"]
doc["started_utc"] = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
rtt = {}
p = out / "system" / "rtt.txt"
if p.exists():
    for line in p.read_text().splitlines():
        ip, _, v = line.partition("=")
        rtt[ip] = None if v in ("", "null") else float(v)
doc["rtt_ms"] = rtt
systems = {}
for f in sorted((out / "system").glob("*.sysinfo.txt")):
    kv = {}
    for line in f.read_text().splitlines():
        if "=" in line and line.split("=", 1)[0].count(" ") == 0:
            k, v = line.split("=", 1)
            kv[k] = v
    systems[f.name.split(".")[0]] = kv
doc["systems"] = systems
b = out / "system" / "builds.txt"
doc["builds"] = b.read_text().split("\n")[:-1] if b.exists() else []
path = out / "session.json"
if path.exists():
    old = json.loads(path.read_text())
    runs = old.get("runs", [])
else:
    runs = []
runs.append({"driver": doc["driver"], "started_utc": doc["started_utc"]})
doc["runs"] = runs
path.write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n")
print(f">> {path}")
PY
}
export SESSION TIER LOCATION RELEASE_TAG RELEASE_URL LOADGEN_SPEC BROKER_SPECS FP_SPECS BROKER_LABELS \
  ACTIVE_REF BROKER_VM_SIZE LOADGEN_VM_SIZE LOADGEN0_VM_SIZE USE_LOCAL_NVME BROKER_DATA_DISK_GIB \
  BROKER_LISTENERS SHARDS REPLICATION_FACTOR LOADGENS BROKER_IPS CLOUD GCP_ZONE GCP_ZONE_ATTEMPTS PROVISIONING MAX_RUN_HOURS \
  PLACEMENT BROKER_LOCAL_SSDS

# fio_baseline <label> <bs> <jobs> [<label> <bs> <jobs>...]: device baseline on
# every broker's /data, 30 s each, with the broker idle.
fio_baseline() {
  local cmds=""
  if [ "${RESUME}" = 1 ] && grep -qs '^fio\.' "${OUT}"/system/*.fio.txt; then
    log "fio baseline already recorded"; return 0
  fi
  while [ "$#" -ge 3 ]; do
    cmds="${cmds}felix-agent fio '$1' '$2' '$3' ${FIO_SECS:-30}
"
    shift 3
  done
  log "fio baseline"
  par_on "${OUT}/system" fio "${cmds}" "${BROKER_VMS[@]}" || true
  grep -h '^fio\.' "${OUT}"/system/*.fio.txt 2>/dev/null | sed 's/^/   /' || true
}

# tagged <name>: the cell name with RUN_TAG inserted before any -tN suffix.
tagged() {
  local name="$1"
  [ -n "${RUN_TAG:-}" ] || { printf '%s' "${name}"; return; }
  if [[ "${name}" =~ ^(.*)(-t[0-9]+)$ ]]; then
    printf '%s-%s%s' "${BASH_REMATCH[1]}" "${RUN_TAG}" "${BASH_REMATCH[2]}"
  else
    printf '%s-%s' "${name}" "${RUN_TAG}"
  fi
}

# pending <name>: whether the cell, or any of its TRIALS trials, still has
# to run. Lets a resumed driver skip a whole block, restart included.
pending() {
  local t
  [ "${RESUME}" = 1 ] || return 0
  [ -e "${OUT}/cells/$(tagged "$1")/done" ] && return 1
  for t in $(seq 1 "${TRIALS}"); do
    [ -e "${OUT}/cells/$(tagged "$1-t${t}")/done" ] || return 0
  done
  return 1
}

want_profile() {
  [ "${PROFILE}" = 1 ] && return 0
  [ -n "${PROFILE_CELLS}" ] && [[ "$1" =~ ${PROFILE_CELLS} ]]
}

# cell_problems <dir>: why a finished cell must not be published, a line each; empty when it may.
# A broker that crashed and came back mid-cell looks slow, not broken.
cell_problems() {
  local dir="$1" vm b a k before after g n
  if [ "${ALLOW_RESTART:-0}" != 1 ]; then
    for vm in "${BROKER_VMS[@]}" "$(cp_vm)"; do
      b="${dir}/${vm}.before.txt"; a="${dir}/${vm}.after.txt"
      for k in boot proc.pid proc.start run.ref; do
        before="$(sed -n "s/^${k}=//p" "${b}" 2>/dev/null | tail -1)"
        after="$(sed -n "s/^${k}=//p" "${a}" 2>/dev/null | tail -1)"
        if [ -z "${before}" ] || [ -z "${after}" ]; then echo "${vm}: no ${k} $([ -n "${before}" ] && echo after || echo before) the cell"; break; fi
        if [ "${before}" != "${after}" ]; then echo "${vm}: restarted during the cell (${k} ${before} -> ${after})"; break; fi
      done
      [ -z "${EXPECT_BUILD:-}" ] || sed -n 's/^run\.ref=//p' "${b}" 2>/dev/null | grep -q "${EXPECT_BUILD}" || echo "${vm}: does not run ${EXPECT_BUILD}"
    done
    n="$(loadgen_sum "${dir}" failed_sends)"
    [ "${n}" = 0 ] || echo "${n} failed sends"
  fi
  for g in $(sed -n 's/^generators=//p' "${dir}/meta.env"); do
    grep -q '^LOADGEN_JSON' "${dir}/${g}.run.txt" 2>/dev/null || echo "${g}: no result"
    [ -z "${EXPECT_BUILD:-}" ] || grep -h 'but the broker says' "${dir}/${g}.run.txt" 2>/dev/null
  done
  if grep -qsx stall_watch=1 "${dir}/meta.env"; then
    for vm in "${BROKER_VMS[@]}"; do [ -s "${dir}/${vm}.stall.jsonl.gz" ] || echo "${vm}: no stall record"; done
  fi
  python3 -I "${here}/summarize.py" --problems "${dir}" || echo "summarize.py could not check the client and the listeners"
}
# loadgen_sum <dir> <field>: summed over the generators; a missing field counts as 0.
loadgen_sum() {
  cat "$1"/*.run.txt 2>/dev/null | python3 -I -c '
import json, sys
n = 0
for line in sys.stdin:
    if line.startswith("LOADGEN_JSON "):
        try:
            n += int(json.loads(line.split(" ", 1)[1]).get(sys.argv[1]) or 0)
        except ValueError:
            pass
print(n)' "$2"
}

# cell <name> <generators> [loadgen flags...]: one measured run on the first
# <generators> generators at once, each running the same flags. Set
# CELL_LOADGEN_ENV for per-cell client knobs. The broker configuration is
# whatever `configure` last applied.
cell() {
  local name ngen="$2" dir lg vm p pids=() rc=0 lg_env="" kv
  name="$(tagged "$1")"
  shift 2
  dir="${OUT}/cells/${name}"
  if [ "${RESUME}" = 1 ] && [ -e "${dir}/done" ]; then
    log "skip ${name} (done)"
    return 0
  fi
  if client_token_due && ! refresh_client_token; then
    echo "!! client token refresh failed; ${name} runs on the current one" >&2
  fi
  if [ -n "${CONFIG_LABEL}" ] && ! configure "${CONFIG_LABEL}" ${CONFIG_ARGS[@]+"${CONFIG_ARGS[@]}"}; then
    FAILED_CELLS="${FAILED_CELLS} ${name}"
    return 0
  fi
  if [ "${ngen}" -gt "${#LOADGEN_VMS[@]}" ]; then
    echo "!! ${name} wants ${ngen} generators; the session has ${#LOADGEN_VMS[@]}" >&2
    ngen="${#LOADGEN_VMS[@]}"
  fi
  local gens=("${LOADGEN_VMS[@]:0:${ngen}}")
  local start_at="" client_mode="" stall_start="" stall_stop=""
  if [ "${STALL_WATCH:-0}" = 1 ]; then
    stall_start="$(stall_start_cmd "${name}")"
    stall_stop="python3 /usr/local/sbin/felix-stall-watch stop '${name}'"
  fi
  case " $* " in
    *" --scenario ingest "*) client_mode="${CELL_CLIENT_MODE:-}" ;;
    # pubsub picks for itself: the cluster client at batch 1, a plain one to the first broker otherwise.
    *" --scenario pubsub "*)
      case " $* " in
        *" --via-entry "*) client_mode=plain ;;
        *" --batch 1 "*) client_mode=cluster ;;
        *" --batch "*) client_mode=plain ;;
        *) client_mode=cluster ;;
      esac ;;
  esac
  fresh_cell_dir "${dir}"
  # shellcheck disable=SC2086 # both are lists of words
  for kv in ${CELL_LOADGEN_ENV:-} ${EXTRA_LOADGEN_ENV}; do lg_env="${lg_env}export ${kv}
"; done
  {
    echo "cell=${name}"
    echo "session=${SESSION}"
    echo "ref=${CURRENT_REF}"
    [ -z "${CELL_ARM:-}" ] || echo "arm=${CELL_ARM}"
    [ -z "${client_mode}" ] || echo "client_mode=${client_mode}"
    case " ${LISTENER_REPORT_ONLY:-} " in *" all "*|*" ${CELL_ARM:-none} "*) echo "listener_check=report" ;; esac
    echo "series=1"
    [ "${STALL_WATCH:-0}" != 1 ] || echo "stall_watch=1"
    # A build named here never counts an append; summarize.py reads accepted bytes for it.
    for kv in ${NO_APPEND_COUNTER_REFS:-}; do case "${CURRENT_REF}" in "${kv}"*) echo "append_counter=none"; break ;; esac; done
    echo "loadgen_ref=$(cat "${here}/sessions/${SESSION}.loadgen-ref" 2>/dev/null || echo "${LOADGEN_SPEC:-}")"
    echo "generators=${gens[*]}"
    echo "args=$*"
    echo "loadgen_env=$(printf '%s' "${lg_env}" | sed 's/^export //' | tr '\n' ' ')"
    echo "started=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf '%s\n' "${CURRENT_OVERRIDES}" | sed 's/^/override./'
  } > "${dir}/meta.env"
  log "cell ${name} (${ngen} gen): $*"

  ( par_on "${dir}" before "felix-agent snapshot" "$(cp_vm)" ) & p=$!
  par_on "${dir}" before "felix-agent snapshot --env
felix-agent sampler-start '${name}'
${stall_start}" "${BROKER_VMS[@]}" || rc=1
  wait "${p}" || rc=1
  par_on "${dir}" armed "felix-agent sampler-start '${name}'" "${gens[@]}" || true
  # Launching generators through run-command staggers them by seconds, so an
  # ingest cell gives them one wall-clock start instead (#723). Taken here,
  # after the snapshots, which take longer than the delay.
  case " $* " in *" --scenario ingest "*) start_at="$(( $(date +%s) + START_DELAY_SECS ))" ;; esac
  echo "start_at=${start_at}" >> "${dir}/meta.env"

  # A stream recreated with another shard count than the cell asks for. Keys kept to one shard ask
  # for 1 on purpose.
  local shards_line="grep -h 'but the broker says' \$e | head -1 || true"
  case " $* " in *" --shards 1 "*) shards_line="" ;; esac

  # The instrument's stderr goes to a file on the VM, and only the tail of
  # stdout comes back: run-command keeps the last ~4 KB of output.
  for lg in "${gens[@]}"; do
    ( run_on_str "${lg}" "set -eu
export FELIX_MTU_UPPER_BOUND=4096
${lg_env}ulimit -n 1048576 || true
mkdir -p /var/tmp/felix-cells
o=/var/tmp/felix-cells/${name}.out; e=/var/tmp/felix-cells/${name}.err
s=\$(date +%s.%N)
# plain has to be asked for on a build whose default is the cluster client.
cl=
if [ -n '${start_at}' ]; then
  h=\$(felix-loadgen --help 2>&1 || true)
  case '${client_mode}' in
    plain) case \"\$h\" in *--no-cluster*) cl=--no-cluster;; esac ;;
    *) case \"\$h\" in *--cluster*) cl=--cluster;; esac ;;
  esac
fi
felix-loadgen --brokers '${BROKER_ADDRS}' --tenant perf --token-file '${TOKEN_FILE}' --environment '${CLOUD:-azure}-${SESSION}-${name}' $* \${cl} ${start_at:+--start-at ${start_at}} > \$o 2> \$e || { echo '!! case failed'; tail -15 \$e; exit 1; }
t=\$(date +%s.%N)
echo gen.launch=\$s
# The steady-state window starts when publishing does, not at the launch.
[ -z '${start_at}' ] || s=\$(awk -v s=\$s -v a='${start_at}' 'BEGIN { printf \"%.3f\\n\", (a > s) ? a : s }')
grep -v '^LOADGEN_JSON' \$o | tail -c 1200
grep '^LOADGEN_JSON' \$o | tail -1
${shards_line}
echo gen.start=\$s
echo gen.end=\$t
echo __RUNOK__" > "${dir}/${lg}.run.txt" 2>&1 ) &
    pids+=("$!")
  done
  # Record once publishing is under way: from the cell's start the window
  # would cover the snapshots, the start delay and the handshakes instead.
  local prof_pid=""
  if want_profile "${name}"; then
    ( [ -n "${start_at}" ] && sleep "$(( start_at + PROFILE_LEAD_SECS - $(date +%s) ))" 2>/dev/null
      par_on "${dir}" profstart "felix-agent profile-start '${name}' ${PROFILE_SECS}" "${BROKER_VMS[@]}" || true ) &
    prof_pid=$!
  fi
  for p in ${pids[@]+"${pids[@]}"}; do wait "${p}" || rc=1; done
  [ -z "${prof_pid}" ] || wait "${prof_pid}" || true

  ( par_on "${dir}" after "felix-agent snapshot" "$(cp_vm)" ) & p=$!
  par_on "${dir}" after "felix-agent sampler-stop '${name}'
felix-agent snapshot
${stall_stop}" "${BROKER_VMS[@]}" || rc=1
  wait "${p}" || rc=1
  par_on "${dir}" after "felix-agent sampler-stop '${name}'" "${gens[@]}" || true
  fetch_series "${dir}" "${name}"
  [ "${STALL_WATCH:-0}" != 1 ] || fetch_stalls "${dir}" "${name}"
  if want_profile "${name}"; then
    par_on "${dir}" profile "felix-agent profile-report '${name}'
felix-agent profile-collapse '${name}'" "${BROKER_VMS[@]}" || true
    for vm in "${BROKER_VMS[@]}"; do
      if fetch_file "${vm}" "/var/tmp/felix-perf/${name}.folded.gz.b64" "${dir}/${vm}.folded.gz.b64"; then
        base64 -d < "${dir}/${vm}.folded.gz.b64" > "${dir}/${vm}.folded.gz" 2>/dev/null \
          || base64 -D < "${dir}/${vm}.folded.gz.b64" > "${dir}/${vm}.folded.gz"
        rm -f "${dir}/${vm}.folded.gz.b64"
      fi
    done
  fi

  finish_cell "${dir}" "${rc}"
  cell_line "${dir}"
  return 0
}

# fresh_cell_dir <dir>: empty, with an earlier invalid try kept beside the results.
fresh_cell_dir() {
  if [ -e "$1/invalid.txt" ]; then
    mkdir -p "${OUT}/cells-invalid"; mv "$1" "${OUT}/cells-invalid/$(basename "$1").$(date +%s)"
  fi
  rm -rf "$1"; mkdir -p "$1"
}

# finish_cell <dir> <rc>: mark the cell done, or say why it is not.
finish_cell() {
  local dir="$1" name why retries
  name="$(basename "${dir}")"
  why="$(cell_problems "${dir}")"
  [ "$2" = 0 ] || why="a remote step failed${why:+
}${why}"
  retries="$(loadgen_sum "${dir}" publish_retries)"
  [ "${retries}" = 0 ] || log "   ${name}: ${retries} publish retries"
  if [ -z "${why}" ]; then
    touch "${dir}/done"
  else
    printf '%s\n' "${why}" > "${dir}/invalid.txt"
    echo "!! ${name} is not valid ($(printf '%s' "${why}" | tr '\n' ';')); recorded and continuing" >&2
    FAILED_CELLS="${FAILED_CELLS} ${name}"
  fi
  return 0
}

# fetch_series <dir> <tag>: each broker's raw sampler series into the cell
# dir. The throughput comes from it, so a cell of cell() without one is not valid.
fetch_series() {
  local dir="$1" tag="$2" vm pids=() p
  for vm in "${BROKER_VMS[@]}"; do
    (
      b64="${dir}/${vm}.series.gz.b64"
      if ! fetch_file "${vm}" "/var/tmp/felix-samples/${tag}.series.gz.b64" "${b64}" 2>/dev/null \
          || ! { base64 -d < "${b64}" 2>/dev/null || base64 -D < "${b64}"; } | gunzip > "${dir}/${vm}.series.tsv"; then
        echo "!! no series from ${vm}" >&2
        rm -f "${dir}/${vm}.series.tsv"
      fi
      rm -f "${b64}"
    ) &
    pids+=("$!")
  done
  for p in ${pids[@]+"${pids[@]}"}; do wait "${p}" || true; done
}

# stall_start_cmd <tag>: the commands that install stall-watch on a broker and start it.
stall_start_cmd() {
  # shellcheck disable=SC2016 # expanded on the VM
  echo "cat > /usr/local/sbin/felix-stall-watch <<'STALL_WATCH_EOF'
$(cat "${here}/remote/stall-watch.py")
STALL_WATCH_EOF
"'url="http://$(sed -n "s/^FELIX_BROKER_METRICS_BIND=//p" /etc/felix/broker.env | tail -1)/metrics"'"
python3 /usr/local/sbin/felix-stall-watch start '$1' \"\$url\""
}

# fetch_stalls <dir> <tag>: each broker's stall record, left compressed.
fetch_stalls() {
  local dir="$1" tag="$2" vm out
  for vm in "${BROKER_VMS[@]}"; do
    out="${dir}/${vm}.stall.jsonl.gz"
    if ! fetch_file "${vm}" "/var/tmp/felix-stall/${tag}.jsonl.gz.b64" "${out}.b64" \
        || ! { base64 -d < "${out}.b64" 2>/dev/null || base64 -D < "${out}.b64"; } > "${out}" || ! gzip -t "${out}"; then
      echo "!! no stall record from ${vm}" >&2; rm -f "${out}"
    fi
    rm -f "${out}.b64"
  done
}

# One line per cell on the console: the steady-state rates from the broker
# series (summarize.py --cell), or, for a cell without a series, what the
# brokers stored against what the clients think they sent.
cell_line() {
  local dir="$1" broker client line
  if line="$(python3 "${here}/summarize.py" --cell "${dir}" 2>/dev/null)" && [ -n "${line}" ]; then
    log "   ${line}"
    return 0
  fi
  broker="$(grep -h '^s.append_mb_s=' "${dir}"/felixperf-broker-*.after.txt 2>/dev/null \
    | awk -F= '{ s += $2 } END { if (NR) printf "%.1f", s; else printf "-" }')"
  client="$(grep -ho '"throughput_mb_s":[0-9.]*' "${dir}"/*.run.txt 2>/dev/null \
    | awk -F: '{ s += $2 } END { if (NR) printf "%.1f", s; else printf "-" }')"
  log "   broker append ${broker} MB/s, client ${client} MB/s"
}

# check_listeners <n>: the brokers bound n client sockets. A flat listener
# sweep must be told apart from "the listeners were never there".
check_listeners() {
  local want="$1" vm got
  par_on "${OUT}/system" listeners "felix-agent snapshot --env" "${BROKER_VMS[@]}" || true
  for vm in "${BROKER_VMS[@]}"; do
    got="$(sed -n 's/^listen.ports=//p' "${OUT}/system/${vm}.listeners.txt" | head -1)"
    if [ "$(printf '%s' "${got}" | tr ',' '\n' | grep -c .)" -ne "${want}" ]; then
      echo "!! ${vm} bound [${got}], wanted ${want} listeners" >&2
      return 1
    fi
    log "   ${vm} listeners: ${got}"
  done
}

# trials <name> <generators> [flags...]: the cell TRIALS times.
trials() {
  local name="$1" t
  shift
  for t in $(seq 1 "${TRIALS}"); do cell "${name}-t${t}" "$@"; done
}

# durable_cell <name> <generators> [flags...]: a cell on a durable stream.
# With WIPE_DURABLE=1 it first wipes /data/felix and drops the page cache,
# restarting the brokers on the staged configuration.
durable_cell() {
  local name
  name="$(tagged "$1")"
  if [ "${RESUME}" = 1 ] && [ -e "${OUT}/cells/${name}/done" ]; then
    log "skip ${name} (done)"; return 0
  fi
  CONFIG_WIPE="${WIPE_DURABLE}" configure "${CONFIG_LABEL}" ${CONFIG_ARGS[@]+"${CONFIG_ARGS[@]}"} || {
    FAILED_CELLS="${FAILED_CELLS} ${name}"; return 0; }
  if [ -n "${DURABLE_PREP:-}" ] && ! "${DURABLE_PREP}"; then
    echo "!! ${DURABLE_PREP} failed; ${name} not run" >&2
    FAILED_CELLS="${FAILED_CELLS} ${name}"; return 0
  fi
  cell "$@"
}

durable_trials() {
  local name="$1" t
  shift
  for t in $(seq 1 "${TRIALS}"); do durable_cell "${name}-t${t}" "$@"; done
}

# ingest_flags <stream> <keys> <publishers-per-generator>: keyed ingest for
# CELL_SECS seconds, so every cell runs as long whatever its shape. PAYLOAD
# (4096) and BATCH (64) shape the records; IN_FLIGHT > 0 sends acked batches
# with that many outstanding per publisher, 0 is fire-and-forget. --keys
# spreads batches over routing keys; 0 would put every record on shard 0.
# --shards lets the loadgen pick key names that cover every shard.
ingest_flags() {
  echo "--scenario ingest --stream $1 --payload-bytes ${PAYLOAD:-4096} --batch ${BATCH:-64} --concurrency $3 --duration-secs ${CELL_SECS:-90} --keys $2${SHARDS:+ --shards ${SHARDS}}${IN_FLIGHT:+ --in-flight ${IN_FLIGHT}}"
}

# shape_pass <tag> <stream> <durable:0|1> <generators> <publishers-per-generator>:
# keyed ingest across record shapes, so the write-up does not lead with the
# best case. Payload x batch x in-flight, where in-flight 0 is fire-and-forget
# and above 0 is acked (the rate a client that waits for its acks gets).
shape_pass() {
  local tag="$1" stream="$2" durable="$3" ngen="$4" per="$5" run=cell p b f t
  [ "${durable}" = 1 ] && run=durable_cell
  for t in $(seq 1 "${SHAPE_TRIALS:-1}"); do
    for p in ${SHAPE_PAYLOADS:-256 1024 4096}; do
      for b in ${SHAPE_BATCHES:-1 64}; do
        for f in ${SHAPE_IN_FLIGHT:-0 64}; do
          # shellcheck disable=SC2046 # ingest_flags prints words
          "${run}" "${tag}-p${p}-b${b}-f${f}-t${t}" "${ngen}" \
            $(PAYLOAD="${p}" BATCH="${b}" IN_FLIGHT="${f}" ingest_flags "${stream}" "${SHARDS}" "${per}")
        done
      done
    done
  done
}

# finalize_features <feature>...: finalize fleet features through the control
# plane, from generator 0 with the operator's own admin credential, renewed
# first when close to expiry. ONE-WAY: run every cell that needs the old
# behaviour first.
finalize_features() {
  local f script="u='http://${CONTROLPLANE_IP}:8080'
felix-agent token-refresh \"\$u\" /home/felix/felix-session/admin.token /home/felix/felix-session/admin.refresh 1800 || true
t=\$(cat /home/felix/felix-session/admin.token)"
  for f in "$@"; do
    script="${script}
curl -fsS -X POST -H \"Authorization: Bearer \$t\" \"\$u/v1/fleet/features/${f}/finalize?dry_run=false\"; echo"
  done
  script="${script}
curl -fsS -H \"Authorization: Bearer \$t\" \"\$u/v1/fleet/features\"; echo"
  log "finalize fleet features: $*"
  agent_on "${LOADGEN_VMS[0]}" "${script}" > "${OUT}/system/fleet-features.txt" 2>&1
}

# write_path_pass <tag> <stream> <durable:0|1>: the #375/#425 shapes against
# one stream. Latency is batch 1 with a per-message ack, on one generator
# (pubsub publishes through the first broker only). Throughput is batch 64,
# fire-and-forget, so on a durable stream the broker's append rate is the
# number and the client's is an enqueue rate. The keyed ingest splits
# INGEST_PUBS total publishers over INGEST_GENS generators.
write_path_pass() {
  local tag="$1" stream="$2" durable="$3" run=trials p n
  [ "${durable}" = 1 ] && run=durable_trials
  for p in 0 256 4096; do
    "${run}" "${tag}-lat-p${p}" 1 --scenario pubsub --stream "${stream}" --payload-bytes "${p}" \
      --fanout 1 --batch 1 --warmup 2000 --total 20000
  done
  for p in 256 4096; do
    "${run}" "${tag}-tp-p${p}" 1 --scenario pubsub --stream "${stream}" --payload-bytes "${p}" \
      --fanout 1 --batch 64 --binary --warmup 2000 --total 500000
  done
  for n in ${INGEST_PUBS:-12 24}; do
    # shellcheck disable=SC2046 # ingest_flags prints words
    "${run}" "${tag}-ingest-c${n}" "${INGEST_GENS:-2}" \
      $(ingest_flags "${stream}" "${SHARDS}" $(( n / ${INGEST_GENS:-2} )))
  done
}

finish() {
  python3 "${here}/summarize.py" "${OUT}" || true
  if [ -n "${FAILED_CELLS}" ]; then
    echo "!! incomplete cells:${FAILED_CELLS}"
    echo "   re-run the same command to retry just those (RESUME=1 skips finished cells)"
  fi
  echo ">> results: ${OUT}/summary.md, ${OUT}/cells.csv"
}
