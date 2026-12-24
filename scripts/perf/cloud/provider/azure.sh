#!/usr/bin/env bash
# shellcheck disable=SC2154,SC2034 # shares the calling script's variables (session.sh, lib.sh)
# Azure provider for the cloud perf harness. Sourced by lib.sh when CLOUD=azure.
# Interface: see provider/README in ../README.md ("Provider interface").
#
# Every operator->VM interaction goes through `az vm run-command invoke`
# (HTTPS to the Azure control plane, no inbound :22). The reasons are in the
# header of lib.sh.

provider_name() { echo azure; }

# The subscription is named or nothing runs: every az call below carries --subscription, so a
# login that defaults to another tenant is never used and `az account set` never changes it.
# AZ_SUBSCRIPTION (the older name in session.env) is accepted as AZURE_SUBSCRIPTION_ID.
_az_subscription() {
  : "${AZURE_SUBSCRIPTION_ID:=${AZ_SUBSCRIPTION:-}}"
  [[ "${AZURE_SUBSCRIPTION_ID}" =~ ^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$ ]] || {
    echo "!! set AZURE_SUBSCRIPTION_ID to the subscription id (a GUID); this harness never uses the default subscription" >&2
    return 1
  }
}
# The binary is looked up once: `command az` inside a function named az misbehaves in a
# backgrounded function on bash 3.2 (macOS).
_AZ_BIN=$(type -P az || true)
#
# A campaign exports RUNCMD_TIMEOUT and AZ_TIMEOUT (seconds) so a hung call cannot outlast the
# loop that polls through it. The limits belong here because this function replaces any az a
# caller defined. Unset, a call takes as long as it takes.
az() {
  local limit="${AZ_TIMEOUT:-}"
  _az_subscription || return 1
  [ "${1:-} ${2:-}" != "vm run-command" ] || limit="${RUNCMD_TIMEOUT:-}"
  case "${1:-}" in
    bicep|version) ;;
    *) set -- "$@" --subscription "${AZURE_SUBSCRIPTION_ID}" ;;
  esac
  set -- "${_AZ_BIN:?az is not installed}" "$@"
  if [ -n "${limit}" ]; then with_timeout "${limit}" "$@"; else "$@"; fi
}

# with_timeout <secs> <cmd>...: the command, killed after secs. timeout(1) where there is one;
# otherwise a background job and a killer.
with_timeout() {
  local secs="$1" p w rc
  shift
  if command -v timeout >/dev/null 2>&1; then timeout -k 10 "${secs}" "$@"; return $?; fi
  if command -v gtimeout >/dev/null 2>&1; then gtimeout -k 10 "${secs}" "$@"; return $?; fi
  "$@" & p=$!
  ( sleep "${secs}"; kill "${p}" 2>/dev/null; sleep 5; kill -9 "${p}" 2>/dev/null ) >/dev/null 2>&1 & w=$!
  wait "${p}"; rc=$?
  kill "${w}" 2>/dev/null; wait "${w}" 2>/dev/null
  return "${rc}"
}

# provider_check: fail early when the CLI is missing or no subscription is named.
provider_check() {
  type -P az >/dev/null || { echo "!! az is not installed" >&2; return 1; }
  _az_subscription
}

provider_default_size() {
  case "$1" in
    controlplane) echo Standard_D2as_v5 ;;
    *) echo Standard_D4as_v5 ;;
  esac
}

# provider_preflight: everything that can fail before something bills. Azure reports a short
# quota itself at deployment time. Sets compiled and my_ip.
provider_preflight() {
  # Compile to plain ARM JSON and deploy THAT, so the deployment never touches
  # az's bundled bicep, which ships the wrong architecture on Apple Silicon
  # (an ELF binary in a macOS install). Prefer a real `bicep` on PATH; fall back
  # to az's, which works once check_version is off and a good binary is in place.
  compiled="${here}/main.json"
  if command -v bicep >/dev/null 2>&1; then
    cli bicep build "${here}/main.bicep" --outfile "${compiled}"
  else
    cli az bicep build --file "${here}/main.bicep" --outfile "${compiled}"
  fi

  # allowedSshCidr no longer gates a working path in (we use run-command, not
  # SSH), but the NSG rule and the parameter remain so a human CAN open a shell
  # for debugging from their own address. 0.0.0.0/0 would be the wrong default;
  # resolve the operator's address and scope the rule to it.
  my_ip="$(curl -fsS https://api.ipify.org)"
}

# provider_run_on <vm> <local-script-file>: run the script on the VM as root
# (dash) and print its combined output. The caller checks for __RUNOK__.
provider_run_on() {
  local _vm="$1" _script="$2" _msg
  _msg="$(az vm run-command invoke \
    --resource-group "${GROUP}" --name "${_vm}" \
    --command-id RunShellScript --scripts @"${_script}" \
    --query 'value[0].message' -o tsv 2>&1)" || {
    printf '%s\n' "${_msg}" >&2
    return 1
  }
  printf '%s\n' "${_msg}"
}

# blob_sas: a read/write SAS URL for this session's artifact container, made on
# first use and cached for 5 h (the SAS lives 6). The container is in the
# session's resource group, so teardown deletes it with everything else.
blob_sas() {
  local cache="${here}/sessions/${SESSION}.blob" acct key exp sas age
  if [ -s "${cache}" ]; then
    age=$(( $(date +%s) - $(stat -f %m "${cache}" 2>/dev/null || stat -c %Y "${cache}") ))
    [ "${age}" -lt 18000 ] && { cat "${cache}"; return 0; }
  fi
  acct="felixperf$(printf '%s' "${GROUP}" | shasum | cut -c1-12)"
  az storage account show -g "${GROUP}" -n "${acct}" -o none 2>/dev/null \
    || az storage account create -g "${GROUP}" -n "${acct}" --sku Standard_LRS \
         --min-tls-version TLS1_2 --allow-blob-public-access false -o none || return 1
  key="$(az storage account keys list -g "${GROUP}" -n "${acct}" --query '[0].value' -o tsv)" || return 1
  az storage container create --account-name "${acct}" --account-key "${key}" -n artifacts -o none || return 1
  exp="$(date -u -v+6H +%Y-%m-%dT%H:%MZ 2>/dev/null || date -u -d '+6 hours' +%Y-%m-%dT%H:%MZ)"
  sas="$(az storage container generate-sas --account-name "${acct}" --account-key "${key}" \
    -n artifacts --permissions rcw --expiry "${exp}" -o tsv)" || return 1
  ( umask 077; printf 'https://%s.blob.core.windows.net/artifacts?%s\n' "${acct}" "${sas}" > "${cache}" )
  cat "${cache}"
}

# provider_fetch_file <vm> <remote-path> <local-path>
provider_fetch_file() {
  local vm="$1" src="$2" dst="$3" sas url
  # One PUT to blob storage and one GET, instead of a run-command per 3 KB.
  if [ "${FETCH_VIA_BLOB:-1}" = 1 ] && sas="$(blob_sas 2>/dev/null)" && [ -n "${sas}" ]; then
    url="${sas%%\?*}/${SESSION}/${vm}/$(date +%s)-$(basename "${src}")?${sas#*\?}"
    if run_on_str "${vm}" "curl -fsS -X PUT -H 'x-ms-blob-type: BlockBlob' --data-binary @'${src}' '${url}'
echo __RUNOK__" >/dev/null 2>&1 && curl -fsS --max-time 300 -o "${dst}" "${url}"; then
      return 0
    fi
    echo "!! blob fetch of ${src} from ${vm} failed; falling back to chunks" >&2
  fi
  fetch_file_chunked "${vm}" "${src}" "${dst}"
}

# provider_vm_names: one VM name per line.
provider_vm_names() { az vm list -g "${GROUP}" --query '[].name' -o tsv; }

# provider_vm_sizes: "name size" per line.
provider_vm_sizes() { az vm list -g "${GROUP}" --query '[].[name,hardwareProfile.vmSize]' -o tsv; }

# provider_create_session: create the network and every VM, then set
# loadgen_ip, loadgen_private_ip, cp_ip, brokers (comma list of private IPs)
# and loadgens (space list of generator names). Reads the session.sh variables.
provider_create_session() {
  local deployment out pid
  cli az group create --name "${group}" --location "${LOCATION}" --tags "felix-perf-id=${session_id}" --output none

  # In the background, so a signal is acted on now and not when the deployment ends.
  out="${FELIX_SCRATCH}/deployment-${SESSION}.json"
  cli az deployment group create \
    --resource-group "${group}" --name session \
    --template-file "${compiled}" \
    --parameters \
      tier="${TIER}" \
      releaseUrl="${release_url}" \
      loadgenRef="${loadgen_spec}" \
      brokerRefs="${broker_specs}" \
      fpRefs="${fp_specs}" \
      brokerCount="${BROKER_COUNT:-3}" \
      loadgenCount="${LOADGEN_COUNT:-1}" \
      brokerVmSize="${BROKER_VM_SIZE:-Standard_D4as_v5}" \
      loadgenVmSize="${LOADGEN_VM_SIZE:-Standard_D4as_v5}" \
      loadgen0VmSize="${LOADGEN0_VM_SIZE:-}" \
      controlPlaneVmSize="${CONTROLPLANE_VM_SIZE:-Standard_D2as_v5}" \
      brokerDataDiskGib="${BROKER_DATA_DISK_GIB:-128}" \
      useLocalNvme="${USE_LOCAL_NVME:-false}" \
      brokerListeners="${BROKER_LISTENERS:-1}" \
      sshPublicKey="$(cat "${SSH_KEY_FILE}")" \
      allowedSshCidr="${my_ip}/32" \
      bootstrapToken="${bootstrap_token}" \
      shutdownTime="${shutdown_time}" \
    --query properties.outputs --output json > "${out}" & pid=$!
  BLOCK_PID="${pid}"
  wait "${pid}"
  BLOCK_PID=""
  deployment="$(cat "${out}")"

  loadgen_ip=$(jq -r .loadgenPublicIp.value <<<"${deployment}")
  loadgen_private_ip=$(jq -r .loadgenPrivateIp.value <<<"${deployment}")
  cp_ip=$(jq -r .controlPlaneIp.value <<<"${deployment}")
  brokers=$(jq -r '.brokerIps.value | join(",")' <<<"${deployment}")
  loadgens=$(jq -r '.loadgenNames.value | join(" ")' <<<"${deployment}")
}

# provider_expected_vms: the VMs main.bicep creates for this session.
provider_expected_vms() {
  local i
  for ((i = 0; i < ${BROKER_COUNT:-3}; i++)); do echo "felixperf-broker-${i}"; done
  echo felixperf-controlplane
  echo felixperf-loadgen
  for ((i = 2; i <= ${LOADGEN_COUNT:-1}; i++)); do echo "felixperf-loadgen-${i}"; done
}

# provider_confirm_stop <HHMM> <vm>...: these are exactly the group's VMs, and Azure holds an
# enabled shutdown at that time, UTC, for each. Anything it cannot read is a failure.
provider_confirm_stop() {
  local at="$1" have want vm got
  shift
  [ "$#" -gt 0 ] || { echo "!! no VMs to confirm a shutdown for" >&2; return 1; }
  have="$(az vm list -g "${GROUP}" --query '[].name' -o tsv 2>/dev/null)" || { echo "!! could not list the VMs of ${GROUP}" >&2; return 1; }
  have="$(printf '%s\n' "${have}" | sort)"; want="$(printf '%s\n' "$@" | sort)"
  [ "${have}" = "${want}" ] || { echo "!! ${GROUP} has VMs [${have//$'\n'/ }], expected [${want//$'\n'/ }]" >&2; return 1; }
  for vm in "$@"; do
    got="$(az resource show -g "${GROUP}" -n "shutdown-computevm-${vm}" --resource-type Microsoft.DevTestLab/schedules \
      --query "join(' ', [properties.status, properties.dailyRecurrence.time, properties.timeZoneId])" -o tsv 2>/dev/null)"
    [ "${got}" = "Enabled ${at} UTC" ] || { echo "!! ${vm}: auto-shutdown is '${got:-missing}', want 'Enabled ${at} UTC'" >&2; return 1; }
  done
}

# provider_set_stop <HHMM> <vm>...: have Azure deallocate them then, whatever happens to this
# machine.
provider_set_stop() {
  local at="$1" vm
  shift
  for vm in "$@"; do
    cli az vm auto-shutdown -g "${GROUP}" -n "${vm}" --time "${at}" -o none \
      || cli az vm auto-shutdown -g "${GROUP}" -n "${vm}" --time "${at}" -o none || return 1
  done
  provider_confirm_stop "${at}" "$@"
}

# provider_set_backstop <hours>: tag the group so a forgotten session is easy to find.
provider_set_backstop() {
  cli az group update --name "${group}" \
    --set "tags.autoTeardownAfter=$(date -u -v+"$1"H '+%Y-%m-%dT%H:%M:%SZ' 2>/dev/null || date -u -d "+$1 hours" '+%Y-%m-%dT%H:%M:%SZ')" \
    --output none
}

# provider_group_state: ours, gone, or a reason it is neither. Ours means it carries the id that
# session.sh gave this session, not only its name.
provider_group_state() {
  local id want
  case "$(az group exists --name "${GROUP}" 2>/dev/null)" in
    false) echo gone; return ;;
    true) ;;
    *) echo "unknown: Azure did not say whether ${GROUP} exists"; return ;;
  esac
  want="$(cat "${FELIX_PERF_STATE}/${SESSION}.id" 2>/dev/null)"
  id="$(az group show --name "${GROUP}" --query 'tags."felix-perf-id"' -o tsv 2>/dev/null)"
  if [ -n "${want}" ] && [ "${id}" = "${want}" ]; then echo ours
  else echo "foreign: ${GROUP} carries id '${id:-none}', this session has '${want:-none}'"; fi
}

# provider_teardown: delete everything the session created, and wait until it is gone.
provider_teardown() {
  local state="" try asked=0
  if [ "${DRY_RUN:-0}" = 1 ]; then cli az group delete --name "${GROUP}" --yes --no-wait; return 0; fi
  for ((try = 0; try < ${TEARDOWN_POLLS:-90}; try++)); do
    state="$(provider_group_state)"
    case "${state}" in
      gone) echo ">> ${GROUP} is gone"; return 0 ;;
      foreign*) echo "!! not deleting: ${state}" >&2; return 1 ;;
      ours)
        # Asked again every few minutes: a deployment being cancelled can refuse the first.
        if [ $((asked % 15)) = 0 ]; then
          echo ">> deleting ${GROUP}"
          az deployment group cancel --resource-group "${GROUP}" --name session -o none 2>/dev/null || true
          az group delete --name "${GROUP}" --yes --no-wait || true
        fi
        asked=$((asked + 1)) ;;
    esac
    sleep "${TEARDOWN_POLL_SECS:-20}"
  done
  echo "!!!! ${GROUP} is not verified deleted (${state}); it may still bill, delete it by hand" >&2
  return 1
}
