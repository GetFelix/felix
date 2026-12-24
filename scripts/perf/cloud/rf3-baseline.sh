#!/usr/bin/env bash
# The baseline arm of both campaigns: an older release measured on the same VMs, paired with
# BUILD_SHA. Sourced, never run.
#
# An arm is NEW_ARM (BUILD_SHA) or BASE_ARM (BASELINE_SHA), and those names, v080 and v062, start
# every cell name and label every file. An arm owns the brokers, the control plane
# and the generators' felix-loadgen together. Switching wipes the brokers, drops the control
# plane's in-memory store and seeds again, so neither arm opens anything the other wrote.
#
# Each arm needs its own loadgen: a 0.8 client refuses a broker without the 0.8 baseline, and a
# 0.8 broker refuses an older client (docs/protocol.md, "0.8 baseline").

# What a new v0.6.2 cluster finalizes at its first registration (NEW_CLUSTER in that tag), in
# prerequisite order. The harness creates its caches before the brokers register, so v0.6.2 does
# not see a new cluster and skips this. Unfinalized, every Quorum ack waits for a control-plane
# report (about 3.5 ms), which is not what a v0.6.2 user gets.
: "${BASELINE_FEATURES:=generation_start majority_ack lease_free_reads fenced_caches jump_hash_routing atomic_commit group_cursor_dependencies stream_incarnations cache_incarnations}"
# A sample of what a 0.8 control plane finalizes itself; the arm is refused without them.
: "${NEW_FEATURES:=generation_start majority_ack lease_free_reads stream_incarnations cache_incarnations raft_memory_shards raft_batch_entries}"
# Latency cells publish without a key, so all of it lands on shard 0. Both arms put that shard's
# leader on this broker (zone 1, beside the generators); else placement decides the distance.
: "${LAT_LEADER:=0}"
: "${NEW_ARM:=v080}"
if [ -n "${BASE_ARM:-}" ]; then :
elif [[ "${BASELINE_REF:-}" =~ ^v[0-9]+\.[0-9] ]]; then BASE_ARM="$(printf '%s' "${BASELINE_REF}" | tr -cd 'a-z0-9-')"
else BASE_ARM="b${BASELINE_SHA:0:8}"; fi
if [ -n "${BASELINE_SHA}" ] && [ "${BASE_ARM}" = "${NEW_ARM}" ]; then
  echo "!! both arms are called ${NEW_ARM}; set NEW_ARM to another name for BUILD_SHA" >&2; exit 2
fi
: "${LF_WAIT_SECS:=45}"   # brokers pick up finalized features on their next control-plane contact

CURRENT_ARM=""
: "${ARM_DIR:=${OUT}/rf3}"   # campaign-final.sh keeps its own

arm_of() { case "$1" in "${BASE_ARM}"-*) echo "${BASE_ARM}" ;; *) echo "${NEW_ARM}" ;; esac; }
arm_build() { if [ "$1" = "${BASE_ARM}" ]; then echo "${BASELINE_SHA}"; else echo "${BUILD_SHA}"; fi; }
arm_loadgen() { if [ "$1" = "${BASE_ARM}" ]; then echo "${BASELINE_LOADGEN_SHA}"; else echo "${LOADGEN_SHA}"; fi; }
arm_features() { if [ "$1" = "${BASE_ARM}" ]; then echo "${BASELINE_FEATURES}"; else echo "${NEW_FEATURES}"; fi; }
# arm_client_mode <arm>: the layout of its ingest clients, see CELL_CLIENT_MODE in cells.sh.
arm_client_mode() { echo cluster; }
# twin_of <base cell>: the BUILD_SHA cell it is paired with.
twin_of() { echo "${NEW_ARM}-${1#"${BASE_ARM}"-}"; }

# record_arms: the builds OUT was measured with. Cells are keyed by name, so another build, or a
# run that drops the baseline halfway, would mix results.
record_arms() {
  local f="${ARM_DIR}/arms" want
  if [ -z "${BASELINE_SHA}" ]; then
    [ ! -s "${f}" ] || { echo "!! ${OUT} holds a baseline comparison; set BASELINE_REF again or use a new OUT" >&2; return 1; }
    return 0
  fi
  want="${NEW_ARM}=${BUILD_SHA} ${NEW_ARM}_loadgen=${LOADGEN_SHA} ${BASE_ARM}=${BASELINE_SHA} ${BASE_ARM}_loadgen=${BASELINE_LOADGEN_SHA}"
  if [ -s "${f}" ]; then
    [ "$(cat "${f}")" = "${want}" ] || { echo "!! ${OUT} was measured with $(cat "${f}"); now ${want}. Use a new OUT" >&2; return 1; }
  elif compgen -G "${OUT}/cells/*/done" >/dev/null; then
    echo "!! ${OUT} has cells from a run without a baseline; they cannot be paired. Use a new OUT" >&2; return 1
  fi
  echo "${want}" > "${f}"
}

# unpair_stale: the VMs were started again and may be on other hosts, so a pair with one half
# done is measured again whole. The old half is kept in cells-unpaired/.
unpair_stale() {
  local spec base twin half
  for spec in "${PSPEC[@]}"; do
    base="${spec%%|*}"
    [ "$(arm_of "${base}")" = "${BASE_ARM}" ] || continue
    twin="$(twin_of "${base}")"
    half=""
    if is_done "${base}" && ! is_done "${twin}"; then half="${base}"; fi
    if is_done "${twin}" && ! is_done "${base}"; then half="${twin}"; fi
    [ -n "${half}" ] || continue
    mkdir -p "${OUT}/cells-unpaired"
    mv "${OUT}/cells/${half}" "${OUT}/cells-unpaired/${half}.$(date +%s)" || return 1
    plog "VMs restarted: ${half} will run again with its other half"
  done
}

# ------------------------------------------------------------------ builds
# ensure_arm_builds: both broker builds served by generator 0 and listed in the inventory (a
# reseed installs what it lists), and both loadgens kept side by side on every generator.
ensure_arm_builds() {
  local arm sha
  for arm in "${NEW_ARM}" "${BASE_ARM}"; do
    sha="$(arm_build "${arm}")"
    if ! grep '^BROKER_LABELS=' "${here}/sessions/${SESSION}.env" | tr '"=' '  ' | grep -qw "${sha}" \
        || ! agent_on "${GENS[0]}" "test -s /srv/felix/${sha}/SHA256SUMS" >/dev/null 2>&1; then
      plog "build: ${arm} ${sha:0:8} is not on generator 0; deploy-ref.sh (15-25 min)"
      SESSION="${SESSION}" "${here}/deploy-ref.sh" "${sha}" > "${ARM_DIR}/build-${arm}.txt" 2>&1 \
        || { plog "FAIL build ${arm} (see ${ARM_DIR}/build-${arm}.txt)"; return 1; }
    fi
  done
  for arm in "${NEW_ARM}" "${BASE_ARM}"; do
    sha="$(arm_loadgen "${arm}")"
    par_on "${OUT}/system" lgcheck "test \"\$(cat /etc/felix/loadgen.arm-${arm}.ref)\" = ${sha}
test -x /usr/local/bin/felix-loadgen.arm-${arm}" "${GENS[@]}" && continue
    if ! par_on "${OUT}/system" lgcheck "grep -q ${sha} /etc/felix/loadgen.ref" "${GENS[@]}"; then
      plog "build: ${arm} loadgen ${sha:0:8}"
      SESSION="${SESSION}" "${here}/deploy-loadgen.sh" "${sha}" > "${ARM_DIR}/build-loadgen-${arm}.txt" 2>&1 \
        || { plog "FAIL loadgen ${arm} (see ${ARM_DIR}/build-loadgen-${arm}.txt)"; return 1; }
    fi
    par_on "${OUT}/system" lgstash "grep -q ${sha} /etc/felix/loadgen.ref
install -m 0755 /usr/local/bin/felix-loadgen /usr/local/bin/felix-loadgen.arm-${arm}
echo ${sha} > /etc/felix/loadgen.arm-${arm}.ref" "${GENS[@]}" \
      || { plog "FAIL could not keep the ${arm} loadgen on every generator"; return 1; }
  done
}

# record_loadgen <arm>: the hash each generator reported, for the smoke check.
record_loadgen() { cat "${OUT}"/system/*.lgarm.txt | grep '^lg\.sha256=' > "${ARM_DIR}/loadgen-$1.txt"; }

use_arm_loadgen() {
  local arm="$1" sha
  sha="$(arm_loadgen "${arm}")"
  par_on "${OUT}/system" lgarm "test \"\$(cat /etc/felix/loadgen.arm-${arm}.ref)\" = ${sha}
install -m 0755 /usr/local/bin/felix-loadgen.arm-${arm} /usr/local/bin/felix-loadgen
echo '${sha} ${sha}' > /etc/felix/loadgen.ref
echo \"lg.sha256=\$(sha256sum /usr/local/bin/felix-loadgen | cut -d' ' -f1)\"" "${GENS[@]}" || return 1
  record_loadgen "${arm}"
  echo "${sha}@${sha}" > "${here}/sessions/${SESSION}.loadgen-ref"
}

# --------------------------------------------------------------- identity
# running_ref <snapshot>: the REF of the binary the process is running, from /proc/<pid>/exe.
running_ref() { sed -n 's/^run\.ref=//p' "$1" 2>/dev/null | tail -1; }

# check_running <build> <snapshot>...: every snapshot names a process of that build.
check_running() {
  local build="$1" f got rc=0
  shift
  for f in "$@"; do
    got="$(running_ref "${f}")"
    case "${got}" in
      *"${build}"*) ;;
      *) echo "$(basename "${f}"): runs '${got:-unknown}', want ${build}"; rc=1 ;;
    esac
  done
  return "${rc}"
}

# features_missing <arm>: the arm's fleet features that its last answer does not list.
features_missing() {
  local enabled f
  enabled=",$(sed -n 's/.*enabled=//p' "${ARM_DIR}/features-$1.txt" 2>/dev/null),"
  for f in $(arm_features "$1"); do
    case "${enabled}" in *",${f},"*) ;; *) printf ' %s' "${f}" ;; esac
  done
}

# arm_features_on <arm>: every broker serving and the arm's fleet features enabled. The whole
# answer is kept in features-<arm>.txt.
arm_features_on() {
  local arm="$1" out missing try
  for try in 1 2 3 4 5 6; do
    [ "${try}" = 1 ] || sleep 10   # brokers count as serving from their next heartbeat
    out="$(cp_remote "curl -fsS -H \"Authorization: Bearer \$t\" \"\$u/v1/fleet/features\" | python3 -c 'import json, sys
d = json.load(sys.stdin)
print(\"__FEAT_BEGIN__serving=%d enabled=%s__FEAT_END__\" % (d[\"serving_nodes\"], \",\".join(sorted(d[\"enabled\"]))))'" 2>/dev/null | extract_between FEAT)"
    case "${out}" in "serving=${NBROKERS} "*) break ;; esac
  done
  echo "${out}" > "${ARM_DIR}/features-${arm}.txt"
  case "${out}" in
    "serving=${NBROKERS} "*) ;;
    *) plog "FAIL ${arm}: fleet answered '${out:-nothing}', want ${NBROKERS} brokers serving"; return 1 ;;
  esac
  missing="$(features_missing "${arm}")"
  [ -z "${missing}" ] || { plog "FAIL ${arm}: fleet features not enabled:${missing}"; return 1; }
}

# ------------------------------------------------------------- the switch
# arm_streams: recreate what the seed made before the features were on. Durable cells
# recreate their own stream.
arm_streams() { reset_streams perf-quorum; }

seed_arm_once() {
  local arm="$1" build="$2" log why vm files=()
  log="${ARM_DIR}/reseed-${arm}-$(date +%H%M%S).txt"
  # Trimmed as well as wiped, so a block does not inherit the last one's worn blocks.
  par_on "${OUT}/system" armstop "felix-agent wipe
fstrim /data || echo trim=failed" "${BROKER_VMS[@]}" || { plog "WARN ${arm}: could not wipe every broker"; return 1; }
  AB_ACTIVE_REF="${build}" SESSION="${SESSION}" "${here}/reseed.sh" > "${log}" 2>&1 \
    || { plog "WARN ${arm}: reseed failed (see ${log})"; return 1; }
  # A 409 before the streams pass means the old tenant survived.
  if sed '/creating streams now that/q' "${log}" | grep -q 'HTTP 409'; then
    plog "WARN ${arm}: the control plane kept the other arm's metadata (see ${log})"; return 1
  fi
  PLACEMENT_PAUSED=0   # a control plane that starts empty is not paused
  distribute_token || return 1
  use_arm_loadgen "${arm}" || { plog "WARN ${arm}: loadgen swap failed"; return 1; }
  if [ "${arm}" = "${BASE_ARM}" ]; then
    # shellcheck disable=SC2046 # a list of words
    finalize_features $(arm_features "${arm}") || { plog "WARN ${arm}: finalize failed (see ${OUT}/system/fleet-features.txt)"; return 1; }
  else
    finalize_incarnations || return 1
  fi
  arm_features_on "${arm}" || return 1
  sleep "${LF_WAIT_SECS}"
  arm_streams || return 1
  par_on "${OUT}/system" running "felix-agent snapshot" "${BROKER_VMS[@]}" "$(cp_vm)" || return 1
  for vm in "${BROKER_VMS[@]}" "$(cp_vm)"; do files+=("${OUT}/system/${vm}.running.txt"); done
  why="$(check_running "${build}" "${files[@]}")" || { plog "FAIL ${arm}: $(printf '%s' "${why}" | tr '\n' ';')"; return 1; }
  ensure_ready
}

# seed_arm <arm>: put the whole cluster on an arm, empty. One retry, because a reseed is a dozen
# remote calls; the caller stops the campaign when it still fails.
seed_arm() {
  local arm="$1" build try
  build="$(arm_build "${arm}")"
  CURRENT_ARM=""; CURRENT_REF=""; CURRENT_OVERRIDES=""
  for try in 1 2; do
    plog "arm ${arm} (${build:0:8}): wipe and seed, attempt ${try}"
    if seed_arm_once "${arm}" "${build}"; then
      CURRENT_ARM="${arm}"
      CELL_CLIENT_MODE="$(arm_client_mode "${arm}")"
      export CELL_ARM="${arm}" EXPECT_BUILD="${build}" CELL_CLIENT_MODE   # for the cells, the NATS scripts' too
      plog "arm ${arm}: formed; $(cat "${ARM_DIR}/features-${arm}.txt")"
      return 0
    fi
  done
  return 1
}

switch_arm() {
  [ "${CURRENT_ARM}" = "$1" ] && return 0
  seed_arm "$1" || die "arm $1 did not form its cluster; stopping rather than measuring one arm"
}

# ---------------------------------------------------------- latency leader
IFS= read -r -d '' PIN_PY <<'PY' || true
import json, sys
stream, want, inflight_path = sys.argv[1:4]
def ours(it):
    return it.get("stream") == stream and str(it.get("kind", "")).lower() != "cache" and it.get("shard") == 0
it = next((i for i in json.load(sys.stdin).get("items", []) if ours(i)), None)
if it is None:
    print("leader=none inflight=0")
    sys.exit(0)
inflight = len([m for m in json.load(open(inflight_path)).get("items", []) if ours(m)])
print("leader=%s inflight=%d" % (it.get("leader"), inflight))
if it.get("leader") != want and not inflight:
    print(json.dumps({"tenant_id": it["tenant_id"], "namespace": it["namespace"], "stream": stream, "shard": 0,
                      "kind": it.get("kind", "stream"), "destination": want, "dry_run": False}))
PY

# pin_lat_leader <stream>: shard 0 led by broker LAT_LEADER, then placement paused.
pin_lat_leader() {
  local s="$1" want deadline out=""
  want="${BROKER_VMS[${LAT_LEADER}]}"
  [ "${PLACEMENT_PAUSED}" = 0 ] || placement_resume
  deadline=$(( $(date +%s) + BAL_WAIT_SECS ))
  while :; do
    out="$(cp_remote "cat > /tmp/pin.py <<'PYEOF'
${PIN_PY}
PYEOF
curl -fsS -H \"Authorization: Bearer \$t\" \"\$u/v1/placement/replication\" > /tmp/pin.repl
curl -fsS -H \"Authorization: Bearer \$t\" \"\$u/v1/shard-moves\" > /tmp/pin.inflight
python3 /tmp/pin.py '${s}' '${want}' /tmp/pin.inflight < /tmp/pin.repl > /tmp/pin.plan
tail -n +2 /tmp/pin.plan > /tmp/pin.move
code=-
[ ! -s /tmp/pin.move ] || code=\$(curl -s -o /tmp/pin.resp -w '%{http_code}' -X POST \"\$u/v1/shard-moves\" -H \"Authorization: Bearer \$t\" -H 'Content-Type: application/json' -d @/tmp/pin.move)
echo \"__PIN_BEGIN__\$(head -n 1 /tmp/pin.plan) move=\${code}__PIN_END__\"" 2>/dev/null | extract_between PIN)"
    if [ "${out}" = "leader=${want} inflight=0 move=-" ]; then
      placement_pause
      [ "${PLACEMENT_PAUSED}" = 1 ] || return 1
      echo "${out}" > "${ARM_DIR}/last-lat-leader.txt"
      return 0
    fi
    [ "$(date +%s)" -lt "${deadline}" ] || break
    sleep "${BAL_POLL_SECS}"
  done
  plog "WARN ${s}: shard 0 is not led by ${want} after ${BAL_WAIT_SECS} s (${out:-no answer}); not measuring"
  return 1
}

# ------------------------------------------------------------- after a cell
# check_cell <name> <durable:0|1>: write identity.txt, and fail unless every broker and the
# control plane ran this arm's build during the cell, each broker process had the staged
# settings, and a durable cell flushed on a majority of the brokers.
check_cell() {
  local name="$1" durable="$2" arm build dir vm line why="" syncs n=0 files=()
  arm="$(arm_of "${name}")"; build="$(arm_build "${arm}")"; dir="${OUT}/cells/${name}"
  for vm in "${BROKER_VMS[@]}" "$(cp_vm)"; do files+=("${dir}/${vm}.before.txt"); done
  why="$(check_running "${build}" "${files[@]}")"
  {
    echo "arm=${arm} build=${build}"
    for vm in "${BROKER_VMS[@]}" "$(cp_vm)"; do echo "${vm} running=$(running_ref "${dir}/${vm}.before.txt")"; done
    echo "loadgen=$(arm_loadgen "${arm}") $(cat "${OUT}"/system/*.lgarm.txt 2>/dev/null | grep '^lg\.sha256=' | sort -u | tr '\n' ' ')"
    echo "features $(cat "${ARM_DIR}/features-${arm}.txt" 2>/dev/null)"
    echo "replication $(cat "${ARM_DIR}/last-replication.txt" 2>/dev/null)"
    case "${name}" in *-lat-*) echo "latency shard 0 $(cat "${ARM_DIR}/last-lat-leader.txt" 2>/dev/null)" ;; esac
  } > "${dir}/identity.txt"
  for vm in "${BROKER_VMS[@]}"; do
    while IFS= read -r line; do
      [ -z "${line}" ] || grep -qxF "env.${line}" "${dir}/${vm}.before.txt" || why="${why}
${vm}: ${line} is not in the broker's environment"
    done <<<"${CURRENT_OVERRIDES}"
    syncs=$(( $(snapval "${dir}/${vm}.after.txt" m.sync_total) - $(snapval "${dir}/${vm}.before.txt" m.sync_total) ))
    echo "${vm} fsyncs_during_cell=${syncs}" >> "${dir}/identity.txt"
    [ "${syncs}" -le 0 ] || n=$((n + 1))
  done
  if [ "${durable}" = 1 ] && [ $((n * 2)) -le "${NBROKERS}" ]; then
    why="${why}
only ${n} of ${NBROKERS} brokers flushed during a durable cell"
  fi
  [ -n "${why}" ] || return 0
  printf 'MISMATCH %s\n' "${why}" >> "${dir}/identity.txt"
  rm -f "${dir}/done"
  plog "FAIL ${name}: $(printf '%s' "${why}" | tr '\n' ';')"
  return 1
}

# unfinished_pairs: planned base cells whose pair is not complete, one line, empty when none.
unfinished_pairs() {
  local spec base out=""
  for spec in "${PSPEC[@]}"; do
    base="${spec%%|*}"
    [ "$(arm_of "${base}")" = "${BASE_ARM}" ] || continue
    is_done "${base}" && is_done "$(twin_of "${base}")" && continue
    out="${out} ${base#"${BASE_ARM}"-}"
  done
  echo "${out# }"
}

# ----------------------------------------------------------- the smoke check
# smoke_numbers <cell dir>: from the generators' own reports, x where one leaves a field out.
smoke_numbers() {
  cat "$1"/*.run.txt 2>/dev/null | python3 -I -c '
import json, sys
rows = [json.loads(l.split(" ", 1)[1]) for l in sys.stdin if l.startswith("LOADGEN_JSON ")]
def total(k):
    v = [r.get(k) for r in rows]
    return "x" if not v or None in v else sum(v)
shards = {int(s) for r in rows for s, n in (r.get("per_shard_acked") or {}).items() if n > 0}
print(len(rows), total("failed_sends"), total("acked_sends"), total("forwarded_sends"), len(shards), max(shards, default=-1))'
}

# smoke_died <cell>: stop, saying why its last try did not count.
smoke_died() {
  die "smoke cell $1 failed twice ($(tr '\n' ';' < "${OUT}/cells/$1/invalid.txt" 2>/dev/null || echo "see ${OUT}/cells/$1")); not starting the measured cells"
}

# smoke_check: PASS or FAIL per line, in smoke-check.txt and the progress log. Every measured cell
# waits for it, on every start.
smoke_check() {
  local out="${ARM_DIR}/smoke-check.txt" arm dir vm n files why hashes=() gens failed acked fwd shards top line at spread
  : > "${out}"
  verdict() {   # verdict <what> <detail> <test>...
    local what="$1" detail="$2"; shift 2
    if "$@"; then echo "PASS ${what}: ${detail}"; else echo "FAIL ${what}: ${detail}"; fi >> "${out}"
  }
  at="$(utc "${DEADLINE}" %H%M)"
  # shellcheck disable=SC2046 # a list of names
  why="$(provider_confirm_stop "${at}" $(vm_names) 2>&1)"
  verdict "shutdown on every VM" "${why:-$(vm_names | wc -l | tr -d ' ') VMs at ${at} UTC}" [ -z "${why}" ]
  n="$(awk -v s="${SESSION}" '$2 == s { v[$3] = $4 } END { print v["until"], (v["rate"] > 0 && v["idle"] > 0) }' "${SPEND_LEDGER}" 2>/dev/null)"
  why="$(spend_by_session 2>&1 | awk -v s="${SESSION}" '$1 == s { print $3 }')"
  verdict "ledger" "until and prices '${n}', session ${why:-unknown}" [ "${n} ${why}" = "${DEADLINE} 1 running" ]
  n="$(grep -cE 'OK fio|^fio +OK' "${ARM_DIR}/preflight.txt" 2>/dev/null)"
  verdict "fio gate" "${n:-0} of ${NBROKERS} brokers" [ "${n}" = "${NBROKERS}" ]

  for arm in "${NEW_ARM}" "${BASE_ARM}"; do
    why=""
    for dir in "${OUT}/cells/${arm}"-*smoke-*; do
      files=()
      for vm in "${BROKER_VMS[@]}" "$(cp_vm)"; do files+=("${dir}/${vm}.before.txt" "${dir}/${vm}.after.txt"); done
      why="${why}$(check_running "$(arm_build "${arm}")" "${files[@]}" | tr '\n' ';')"
    done
    verdict "${arm} build on the brokers and control plane" "${why:-$(arm_build "${arm}")}" [ -z "${why}" ]
    why="$(features_missing "${arm}")"
    verdict "${arm} features" "${why:-enabled}" [ -z "${why}" ]
    n="$(wc -l < "${ARM_DIR}/loadgen-${arm}.txt" 2>/dev/null | tr -d ' ')"
    line="$(sort -u "${ARM_DIR}/loadgen-${arm}.txt" 2>/dev/null)"
    hashes+=("${line}")
    verdict "${arm} loadgen on every generator" "${n:-0} of ${#GENS[@]}: ${line:-none}" \
      [ "${n:-0} $(printf '%s\n' "${line}" | grep -c .)" = "${#GENS[@]} 1" ]

    dir="$(echo "${OUT}/cells/${arm}"-*smoke-dur-*)"
    read -r gens failed acked fwd shards top <<<"$(smoke_numbers "${dir}")"
    verdict "${arm} failed_sends" "${failed} from ${gens} of ${NGEN} generators" [ "${gens} ${failed}" = "${NGEN} 0" ]
    verdict "${arm} forwarded_sends" "${fwd} of ${acked}" \
      awk -v f="${fwd}" -v a="${acked}" 'BEGIN { exit !(f != "x" && a != "x" && a + 0 > 0 && f <= a / 100) }'
    # The smoke cell passes no --shards, so the loadgen spread its keys over what the broker told it.
    verdict "${arm} shards" "acks from ${shards}, the highest ${top}; want ${SHARDS}" [ "${shards} ${top}" = "${SHARDS} $((SHARDS - 1))" ]
    # Every broker has to have bound the listeners the plan asks for, and show how they were used.
    want="$(printf ' %s' "${BASE_B}" | sed -n 's/.* FELIX_QUIC_LISTENERS=\([0-9]*\).*/\1/p')"
    spread="$(python3 -I "${here}/summarize.py" --listeners "${dir}")"
    n="$(printf '%s\n' "${spread}" | awk -v w="${want:-0}" 'NF == w + 1 { n++ } END { print n + 0 }')"
    why="$(python3 -I "${here}/summarize.py" --problems "${dir}" 2>&1 | tr '\n' ';')"
    verdict "${arm} listeners" "${why:-$(printf '%s' "${spread:-no packet counts}" | tr '\n' ';')} (${n} of ${NBROKERS} brokers used ${want:-?})" \
      [ "${why}${n}" = "${NBROKERS}" ]
    n=0
    for vm in "${BROKER_VMS[@]}"; do
      [ "$(snapval "${dir}/${vm}.after.txt" m.sync_total)" -le "$(snapval "${dir}/${vm}.before.txt" m.sync_total)" ] || n=$((n + 1))
    done
    verdict "${arm} fsyncs" "on ${n} of ${NBROKERS} brokers" [ "${n}" = "${NBROKERS}" ]
  done
  verdict "loadgens differ" "${hashes[*]}" [ "${hashes[0]}" != "${hashes[1]}" ]
  while IFS= read -r line; do plog "smoke ${line}"; done < "${out}"
  ! grep -q '^FAIL' "${out}"
}

# after_smoke: called before each measured piece of work; the first call checks.
SMOKE_OK=0
after_smoke() {
  if [ "${PAUSE_ONLY:-0}" = 1 ] && [ "${SMOKE_OK}" = 0 ]; then
    pause_smoke_check || die "the smoke check failed (see ${ARM_DIR}/smoke-check.txt); not starting the other cells"
    SMOKE_OK=1
  fi
  if [ -n "${BASELINE_SHA}" ] && [ "${SMOKE_OK}" = 0 ]; then
    smoke_check || die "the smoke check failed (see ${ARM_DIR}/smoke-check.txt); not starting the measured cells"
    SMOKE_OK=1
  fi
  [ "${SMOKE_ONLY}" = 0 ] || { plog "SMOKE_ONLY=1: stopping here"; plog DONE; exit 0; }
}
