#!/usr/bin/env bash
# The baseline arm of campaign-rf3.sh: an older release measured on the same VMs, paired with
# BUILD_SHA. Sourced by campaign-rf3.sh after cells.sh and rf3-streams.sh; never run.
#
# An arm is "new" (BUILD_SHA) or "base" (BASELINE_SHA). It owns the brokers, the control plane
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

CURRENT_ARM=""

arm_of() { case "$1" in rf3-base-*) echo base ;; *) echo new ;; esac; }
arm_build() { if [ "$1" = base ]; then echo "${BASELINE_SHA}"; else echo "${BUILD_SHA}"; fi; }
arm_loadgen() { if [ "$1" = base ]; then echo "${BASELINE_LOADGEN_SHA}"; else echo "${LOADGEN_SHA}"; fi; }
arm_features() { if [ "$1" = base ]; then echo "${BASELINE_FEATURES}"; else echo "${NEW_FEATURES}"; fi; }
# twin_of <base cell>: the BUILD_SHA cell it is paired with.
twin_of() { echo "rf3-${1#rf3-base-}"; }

# record_arms: the builds OUT was measured with. Cells are keyed by name, so another build, or a
# run that drops the baseline halfway, would mix results.
record_arms() {
  local f="${OUT}/rf3/arms" want
  if [ -z "${BASELINE_SHA}" ]; then
    [ ! -s "${f}" ] || { echo "!! ${OUT} holds a baseline comparison; set BASELINE_REF again or use a new OUT" >&2; return 1; }
    return 0
  fi
  want="new=${BUILD_SHA} new_loadgen=${LOADGEN_SHA} base=${BASELINE_SHA} base_loadgen=${BASELINE_LOADGEN_SHA}"
  if [ -s "${f}" ]; then
    [ "$(cat "${f}")" = "${want}" ] || { echo "!! ${OUT} was measured with $(cat "${f}"); now ${want}. Use a new OUT" >&2; return 1; }
  elif compgen -G "${OUT}/cells/rf3-*/done" >/dev/null; then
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
    [ "$(arm_of "${base}")" = base ] || continue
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
  local arm sha channel
  for arm in new base; do
    sha="$(arm_build "${arm}")"
    if ! grep '^BROKER_LABELS=' "${here}/sessions/${SESSION}.env" | tr '"=' '  ' | grep -qw "${sha}" \
        || ! agent_on "${GENS[0]}" "test -s /srv/felix/${sha}/SHA256SUMS" >/dev/null 2>&1; then
      plog "build: ${arm} ${sha:0:8} is not on generator 0; deploy-ref.sh (15-25 min)"
      SESSION="${SESSION}" "${here}/deploy-ref.sh" "${sha}" > "${OUT}/rf3/build-${arm}.txt" 2>&1 \
        || { plog "FAIL build ${arm} (see ${OUT}/rf3/build-${arm}.txt)"; return 1; }
    fi
  done
  for arm in new base; do
    sha="$(arm_loadgen "${arm}")"
    par_on "${OUT}/system" lgcheck "test \"\$(cat /etc/felix/loadgen.arm-${arm}.ref)\" = ${sha}
test -x /usr/local/bin/felix-loadgen.arm-${arm}" "${GENS[@]}" && continue
    if ! par_on "${OUT}/system" lgcheck "grep -q ${sha} /etc/felix/loadgen.ref" "${GENS[@]}"; then
      # A release pins its own compiler, and rustup may be set not to fetch one on demand.
      channel="$(git -C "${here}" show "${sha}:rust-toolchain.toml" 2>/dev/null | sed -n 's/^channel *= *"\(.*\)"/\1/p')"
      [ -z "${channel}" ] || par_on "${OUT}/system" toolchain "sudo -u felix env HOME=/home/felix /home/felix/.cargo/bin/rustup toolchain install ${channel} --profile minimal --component rustfmt,clippy" "${GENS[@]}" \
        || plog "WARN could not install Rust ${channel} on every generator"
      plog "build: ${arm} loadgen ${sha:0:8}"
      SESSION="${SESSION}" "${here}/deploy-loadgen.sh" "${sha}" > "${OUT}/rf3/build-loadgen-${arm}.txt" 2>&1 \
        || { plog "FAIL loadgen ${arm} (see ${OUT}/rf3/build-loadgen-${arm}.txt)"; return 1; }
    fi
    par_on "${OUT}/system" lgstash "grep -q ${sha} /etc/felix/loadgen.ref
install -m 0755 /usr/local/bin/felix-loadgen /usr/local/bin/felix-loadgen.arm-${arm}
echo ${sha} > /etc/felix/loadgen.arm-${arm}.ref" "${GENS[@]}" \
      || { plog "FAIL could not keep the ${arm} loadgen on every generator"; return 1; }
  done
}

use_arm_loadgen() {
  local arm="$1" sha
  sha="$(arm_loadgen "${arm}")"
  par_on "${OUT}/system" lgarm "test \"\$(cat /etc/felix/loadgen.arm-${arm}.ref)\" = ${sha}
install -m 0755 /usr/local/bin/felix-loadgen.arm-${arm} /usr/local/bin/felix-loadgen
echo '${sha} ${sha}' > /etc/felix/loadgen.ref
echo \"lg.sha256=\$(sha256sum /usr/local/bin/felix-loadgen | cut -d' ' -f1)\"" "${GENS[@]}" || return 1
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

# arm_features_on <arm>: three brokers serving and the arm's fleet features enabled. The whole
# answer is kept in rf3/features-<arm>.txt.
arm_features_on() {
  local arm="$1" out f enabled missing="" try
  for try in 1 2 3 4 5 6; do
    [ "${try}" = 1 ] || sleep 10   # brokers count as serving from their next heartbeat
    out="$(cp_remote "curl -fsS -H \"Authorization: Bearer \$t\" \"\$u/v1/fleet/features\" | python3 -c 'import json, sys
d = json.load(sys.stdin)
print(\"__FEAT_BEGIN__serving=%d enabled=%s__FEAT_END__\" % (d[\"serving_nodes\"], \",\".join(sorted(d[\"enabled\"]))))'" 2>/dev/null | extract_between FEAT)"
    case "${out}" in "serving=${NBROKERS} "*) break ;; esac
  done
  echo "${out}" > "${OUT}/rf3/features-${arm}.txt"
  case "${out}" in
    "serving=${NBROKERS} "*) ;;
    *) plog "FAIL ${arm}: fleet answered '${out:-nothing}', want ${NBROKERS} brokers serving"; return 1 ;;
  esac
  enabled=",${out#*enabled=},"
  for f in $(arm_features "${arm}"); do
    case "${enabled}" in *",${f},"*) ;; *) missing="${missing} ${f}" ;; esac
  done
  [ -z "${missing}" ] || { plog "FAIL ${arm}: fleet features not enabled:${missing}"; return 1; }
}

# ------------------------------------------------------------- the switch
seed_arm_once() {
  local arm="$1" build="$2" log why vm files=()
  log="${OUT}/rf3/reseed-${arm}-$(date +%H%M%S).txt"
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
  if [ "${arm}" = base ]; then
    # shellcheck disable=SC2046 # a list of words
    finalize_features $(arm_features base) || { plog "WARN ${arm}: finalize failed (see ${OUT}/system/fleet-features.txt)"; return 1; }
  else
    finalize_incarnations || return 1
  fi
  arm_features_on "${arm}" || return 1
  sleep "${LF_WAIT_SECS}"
  # The seed made this one before the features were on; durable cells recreate theirs.
  reset_streams perf-quorum || return 1
  par_on "${OUT}/system" running "felix-agent snapshot --env --running" "${BROKER_VMS[@]}" "$(cp_vm)" || return 1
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
      plog "arm ${arm}: formed; $(cat "${OUT}/rf3/features-${arm}.txt")"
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
      echo "${out}" > "${OUT}/rf3/last-lat-leader.txt"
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
  mv "${OUT}/rf3/${name}.cp.txt" "${dir}/$(cp_vm).before.txt" 2>/dev/null
  for vm in "${BROKER_VMS[@]}" "$(cp_vm)"; do files+=("${dir}/${vm}.before.txt"); done
  why="$(check_running "${build}" "${files[@]}")"
  {
    echo "arm=${arm} build=${build}"
    for vm in "${BROKER_VMS[@]}" "$(cp_vm)"; do echo "${vm} running=$(running_ref "${dir}/${vm}.before.txt")"; done
    echo "loadgen=$(arm_loadgen "${arm}") $(cat "${OUT}"/system/*.lgarm.txt 2>/dev/null | grep '^lg\.sha256=' | sort -u | tr '\n' ' ')"
    echo "features $(cat "${OUT}/rf3/features-${arm}.txt" 2>/dev/null)"
    echo "replication $(cat "${OUT}/rf3/last-replication.txt" 2>/dev/null)"
    case "${name}" in *-lat-*) echo "latency shard 0 $(cat "${OUT}/rf3/last-lat-leader.txt" 2>/dev/null)" ;; esac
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
    [ "$(arm_of "${base}")" = base ] || continue
    is_done "${base}" && is_done "$(twin_of "${base}")" && continue
    out="${out} ${base#rf3-base-}"
  done
  echo "${out# }"
}
