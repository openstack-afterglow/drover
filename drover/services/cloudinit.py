"""k3s cloud-init / Ignition 템플릿 렌더링."""

import base64
import gzip
import json
import shlex
from pathlib import Path
from typing import Any, NamedTuple

from jinja2 import Environment, FileSystemLoader, StrictUndefined

from drover.utils.ssh_keys import normalize_ssh_public_key

TEMPLATE_DIR = Path(__file__).parent.parent / "templates"
_jinja = Environment(
    loader=FileSystemLoader(str(TEMPLATE_DIR)),
    undefined=StrictUndefined,
    trim_blocks=True,
    lstrip_blocks=True,
    # YAML/Bash 출력 — HTML autoescape 비활성. 사용자 입력은 반드시 `| shlex_quote`.
    autoescape=False,
)
_jinja.filters["shlex_quote"] = shlex.quote

OS_TYPE_UBUNTU = "ubuntu"
OS_TYPE_FCOS = "fcos"
VALID_OS_TYPES = {OS_TYPE_UBUNTU, OS_TYPE_FCOS}

# K3s default Pod CIDR (Drover does not override --cluster-cidr).
K3S_CLUSTER_CIDR = "10.42.0.0/16"
# Guest images may install source-address policy rules for multi-NIC routing
# (image-builder pbrutil: priority 30000). Their per-NIC tables omit CNI routes, so
# Pod-bound replies from a node address leave through the NIC gateway instead of
# cni0/flannel. This rule must be evaluated before those source rules.
K3S_POD_ROUTE_RULE_PRIORITY = 29999
_K3S_POD_ROUTE_SCRIPT = "/usr/local/sbin/afterglow-k3s-pod-route.sh"
_K3S_POD_ROUTE_UNIT = "afterglow-k3s-pod-route.service"


# Ubuntu cloud images provide the base shell tools (including timeout) and Python
# for cloud-init. Only these formerly unconditional APT packages are optional.
_ENSURE_BOOTSTRAP_PACKAGES = r"""#!/bin/bash
set -euo pipefail

missing_packages() {
  missing=()
  for cmd in "$@"; do
    command -v "$cmd" >/dev/null 2>&1 || missing+=("$cmd")
  done
}

export DEBIAN_FRONTEND=noninteractive
for attempt in 1 2; do
  missing_packages "$@"
  [ "${#missing[@]}" -gt 0 ] || exit 0
  echo "[k3s-bootstrap] Missing commands (attempt $attempt/2): ${missing[*]}" >&2
  if timeout -k 5s 45s apt-get -o APT::Update::Error-Mode=any update >&2; then
    timeout -k 5s 90s apt-get -y -o DPkg::Lock::Timeout=15 install "${missing[@]}" >&2 || true
  fi
  missing_packages "$@"
  [ "${#missing[@]}" -gt 0 ] || exit 0
  if [ "$attempt" -eq 1 ]; then sleep 2; fi
done

printf '%s\n' "required bootstrap commands unavailable after APT retry: ${missing[*]}"
exit 1
"""

# This helper is sourced by the Ubuntu and FCOS install scripts. Never run a
# baked executable to discover its version; authenticate the exact release bytes.
_K3S_PAYLOAD = r"""#!/bin/bash
prepare_k3s_payload() {
  local version="$1" arch binary archive cache checksums binary_sha archive_sha
  local bin_dir=/usr/local/bin images_dir=/var/lib/rancher/k3s/agent/images
  export INSTALL_K3S_SKIP_DOWNLOAD=false

  [[ "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+([-+][a-zA-Z0-9.+-]+)?$ ]] || return 0
  case "$(uname -m)" in
    x86_64) arch=amd64; binary=k3s ;;
    aarch64|arm64) arch=arm64; binary=k3s-arm64 ;;
    *) return 0 ;;
  esac
  archive="k3s-airgap-images-${arch}.tar.zst"
  cache="/opt/k3s-cache/${version}"
  [ -f "${cache}/${binary}" ] && [ -f "${cache}/${archive}" ] || return 0

  if ! checksums=$(curl -fsSL --proto '=https' --proto-redir '=https' --connect-timeout 3 --max-time 10 \
      "https://github.com/k3s-io/k3s/releases/download/${version}/sha256sum-${arch}.txt"); then
    echo "[k3s-bootstrap] No upstream cache checksums; using normal installer download" >&2
    return 0
  fi
  binary_sha=$(awk -v asset="$binary" '$2 == asset || $2 == "*" asset {print $1}' <<< "$checksums")
  archive_sha=$(awk -v asset="$archive" '$2 == asset || $2 == "*" asset {print $1}' <<< "$checksums")
  if ! [[ "$binary_sha" =~ ^[a-fA-F0-9]{64}$ && "$archive_sha" =~ ^[a-fA-F0-9]{64}$ ]] || \
     ! (cd "$cache" && printf '%s  %s\n' "$binary_sha" "$binary" "$archive_sha" "$archive" | sha256sum -c - >/dev/null); then
    echo "[k3s-bootstrap] Cached payload checksum mismatch; using normal installer download" >&2
    return 0
  fi

  # Match the upstream installer's writable path selection on immutable guests.
  if [ ! -w "$bin_dir" ] && [ -d /opt/bin ]; then bin_dir=/opt/bin; fi
  # Do not run the installer on a partially staged cache hit. The temporary
  # image name is not a supported K3s archive extension.
  install -d "$images_dir" && \
    install -m 0644 "${cache}/${archive}" "${images_dir}/${archive}.tmp" && \
    mv -f "${images_dir}/${archive}.tmp" "${images_dir}/${archive}" && \
    install -m 0755 "${cache}/${binary}" "${bin_dir}/k3s" || return 1
  export INSTALL_K3S_BIN_DIR="$bin_dir"
  export INSTALL_K3S_SKIP_DOWNLOAD=binary
  echo "[k3s-bootstrap] Using verified cached k3s payload for ${version} (${arch})" >&2
}
"""


# First boot can step the wall clock (NTP) exactly when a late network recovers,
# which also moves Bash's SECONDS. Measure wait budgets with the kernel uptime.
_NOW_FUNCTION = r"""now() {
  if ! { IFS=. read -r NOW _ < /proc/uptime; } 2>/dev/null; then NOW="${SECONDS}"; fi
}"""

# The only texts a server guest may report. Never add command output or variables.
_BOOTSTRAP_FAILURES = {
    "required_commands": "required bootstrap commands unavailable after APT retry",
    "network_pin": "primary network pin missing (server VM network not ready or not identifiable)",
    "kms_socket": "KMS socket not ready after 120s",
    "k3s_install": "k3s installation failed",
    "kubeconfig": "kubeconfig not found after 10min",
    "apiserver": "kube-apiserver not ready after 10min",
    "restart_loop": "k3s restart loop detected",
    "node_token": "k3s node-token not found after 5min",
}
_BOOTSTRAP_FAILURE_REPORTER = "/opt/k3s/report-bootstrap-failure.sh"

# Bodies are JSON-encoded by Drover: FCOS has no Python, and the Ubuntu preflight
# can fail with neither curl nor jq. The body reaches the HTTP client on stdin.
#
# Retry only when the request cannot have been processed. The API consumes the
# one-time token first, and answers a reused token by failing every operation that
# waits for a callback, so an unanswered request must not be repeated.
_BOOTSTRAP_FAILURE_SCRIPT = r"""#!/bin/bash
# Usage: report-bootstrap-failure.sh STEP
set -uo pipefail
URL=__URL__
BUDGET_SECONDS=__BUDGET_SECONDS__
DELAY=__INITIAL_DELAY_SECONDS__
MARKER="${0%/*}/bootstrap-failure-reported"
STEP="${1:-}"
case "${STEP}" in
__BODIES__
  *) echo "[k3s-bootstrap] unknown failure step" >&2; exit 2 ;;
esac

log() { echo "[k3s-bootstrap] failure report (${STEP}): $*" >&2; }
__NOW__

# Print "<HTTP status> <0 when the request was never sent>".
send() {
  if command -v curl >/dev/null 2>&1; then
    printf '%s' "${BODY}" | curl -s -o /dev/null -w '%{http_code} %{time_pretransfer}' \
      --connect-timeout 5 --max-time 15 -X POST -H 'Content-Type: application/json' \
      --data-binary @- "${URL}" 2>/dev/null
    return 0
  fi
  # The 45 s limit only cuts off name resolution, which has no timeout in Python.
  printf '%s' "${BODY}" | timeout -k 2s 45s python3 -c '
import sys
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None

request = Request(sys.argv[1], data=sys.stdin.buffer.read(), headers={"Content-Type": "application/json"})
try:
    print(build_opener(NoRedirect).open(request, timeout=10).status, 1)
except HTTPError as error:
    print(error.code, 1)
except URLError:
    print("000 0")
except Exception:
    print("000 1")
' "${URL}" 2>/dev/null
  return 0
}

now
DEADLINE=$((NOW + BUDGET_SECONDS))
while :; do
  RESULT="$(send)"
  case "${RESULT}" in
    2??\ *) log "delivered"; : > "${MARKER}"; exit 0 ;;
    ''|'000 0'|'000 0.000000'|408\ *|425\ *|429\ *|503\ *) ;;
    *) log "stopped without retry (HTTP ${RESULT%% *})"; : > "${MARKER}"; exit 1 ;;
  esac
  now
  if [ $((NOW + DELAY)) -ge "${DEADLINE}" ]; then
    log "gave up after ${BUDGET_SECONDS}s (HTTP ${RESULT%% *})"
    exit 1
  fi
  log "not delivered (HTTP ${RESULT%% *}); retrying in ${DELAY}s"
  sleep "${DELAY}"
  DELAY=$((DELAY * 2))
  if [ "${DELAY}" -gt 30 ]; then DELAY=30; fi
done
"""


class UserdataResult(NamedTuple):
    """cloud-init 또는 Ignition userdata 렌더링 결과."""

    data: str  # Nova user_data로 전달할 값
    config_drive: bool  # FCOS는 config_drive=True 필요


def _b64(text: str) -> str:
    """문자열을 base64로 인코딩하여 반환."""
    return base64.b64encode(text.encode()).decode()


def _validate_pin_input(name: str, value: str) -> str:
    if not isinstance(value, str) or not value or any(ord(char) < 0x20 or ord(char) == 0x7F for char in value):
        raise ValueError(f"{name}이 비어 있거나 제어 문자를 포함합니다")
    return value


def verify_no_service_password(text: str, settings: Any = None) -> None:
    """Ensure rendered cloud-init or manifest content does not contain service password."""
    from drover.config import get_settings

    if settings is None:
        try:
            settings = get_settings()
        except Exception:
            settings = None
    if settings and getattr(settings, "os_password", None) and settings.os_password.strip():
        pwd = settings.os_password.strip()
        if pwd in text:
            raise ValueError("Rendered output contains service os_password")


def _build_bootstrap_failure_reporter(
    callback_url: str,
    callback_token: str,
    *,
    budget_seconds: int = 300,
    initial_delay_seconds: int = 2,
) -> str:
    """Build the reporter shared by every server bootstrap failure path."""
    bodies = "\n".join(
        f"  {step}) BODY="
        + shlex.quote(json.dumps({"token": callback_token, "success": False, "error": error}))
        + " ;;"
        for step, error in _BOOTSTRAP_FAILURES.items()
    )
    return (
        _BOOTSTRAP_FAILURE_SCRIPT.replace("__NOW__", _NOW_FUNCTION)
        .replace("__BUDGET_SECONDS__", str(budget_seconds))
        .replace("__INITIAL_DELAY_SECONDS__", str(initial_delay_seconds))
        .replace("__URL__", shlex.quote(callback_url + "/v1/callback"))
        .replace("__BODIES__", bodies)
    )


def _build_k3s_network_pin_script(
    *,
    primary_network_id: str,
    server: bool,
    rancher_dir: str = "/etc/rancher/k3s",
    sys_class_net_dir: str = "/sys/class/net",
    metadata_url: str = "http://169.254.169.254/openstack/latest/network_data.json",
    wait_seconds: int = 180,
    poll_seconds: int = 1,
) -> str:
    """Build the first-boot script that pins K3s to the creation network."""
    primary_network_id = _validate_pin_input("primary_network_id", primary_network_id)
    rancher_dir = _validate_pin_input("rancher_dir", rancher_dir)
    sys_class_net_dir = _validate_pin_input("sys_class_net_dir", sys_class_net_dir)
    metadata_url = _validate_pin_input("metadata_url", metadata_url)
    if wait_seconds < 0 or poll_seconds < 0:
        raise ValueError("wait_seconds와 poll_seconds는 0 이상이어야 합니다")

    primary_network_id_q = shlex.quote(primary_network_id)
    rancher_dir_q = shlex.quote(rancher_dir)
    sys_class_net_dir_q = shlex.quote(sys_class_net_dir)
    metadata_url_q = shlex.quote(metadata_url)
    server_yaml = 'advertise-address: "${AFTERGLOW_K3S_NODE_IP}"\n' if server else ""
    return (
        r"""#!/bin/bash
set -euo pipefail

PRIMARY_NETWORK_ID=__PRIMARY_NETWORK_ID__
RANCHER_DIR=__RANCHER_DIR__
SYS_CLASS_NET_DIR=__SYS_CLASS_NET_DIR__
METADATA_URL=__METADATA_URL__
WAIT_SECONDS=__WAIT_SECONDS__
POLL_SECONDS=__POLL_SECONDS__
ENV_FILE="${RANCHER_DIR}/afterglow-primary-network.env"
YAML_FILE="${RANCHER_DIR}/config.yaml.d/10-afterglow-primary-network.yaml"
PIN_LOCK_FILE="${RANCHER_DIR}/afterglow-primary-network.lock"
NIC_HANDLER="${AFTERGLOW_NIC_HANDLER:-/usr/local/sbin/afterglow-nic-up.sh}"

log() { echo "[afterglow-k3s-pin] $*" | systemd-cat -t afterglow-k3s-pin 2>/dev/null || echo "[afterglow-k3s-pin] $*" >&2; }
fail() { log "ERROR: primary network pin missing: $*"; exit 1; }

__NOW__

is_ipv4() {
  local value="$1" part
  local -a octets
  IFS=. read -r -a octets <<< "${value}"
  [ "${#octets[@]}" -eq 4 ] || return 1
  for part in "${octets[@]}"; do
    [[ "${part}" =~ ^[0-9]{1,3}$ ]] || return 1
    [ "${part}" -le 255 ] || return 1
  done
}

is_iface() {
  [[ "$1" =~ ^[A-Za-z0-9_.:-]{1,15}$ ]]
}

physical_ifaces() {
  local entry iface
  for entry in "${SYS_CLASS_NET_DIR}"/*; do
    [ -d "${entry}" ] || continue
    [ -e "${entry}/device" ] || continue
    iface="${entry##*/}"
    is_iface "${iface}" || continue
    printf '%s\n' "${iface}"
  done
}

global_ipv4() {
  local iface="$1" addr
  local -a addresses=()
  while read -r addr; do
    [ -n "${addr}" ] && addresses+=("${addr}")
  done < <(ip -4 -o addr show dev "${iface}" scope global 2>/dev/null | awk '{split($4, a, "/"); print a[1]}')
  [ "${#addresses[@]}" -eq 1 ] || return 1
  is_ipv4 "${addresses[0]}" || return 1
  printf '%s\n' "${addresses[0]}"
}

command -v flock >/dev/null 2>&1 || fail "flock is unavailable"
mkdir -p "${RANCHER_DIR}/config.yaml.d"
chmod 700 "${RANCHER_DIR}/config.yaml.d"
exec 9>"${PIN_LOCK_FILE}"
chmod 600 "${PIN_LOCK_FILE}"
flock -x 9

AFTERGLOW_K3S_NODE_IP=""
AFTERGLOW_K3S_PRIMARY_IFACE=""
if [ -e "${ENV_FILE}" ]; then
  _pin_lines=()
  while IFS= read -r _line || [ -n "${_line}" ]; do
    _pin_lines+=("${_line}")
  done < "${ENV_FILE}" || fail "cannot read ${ENV_FILE}"
  [ "${#_pin_lines[@]}" -eq 2 ] || fail "invalid environment file"
  [[ "${_pin_lines[0]}" =~ ^AFTERGLOW_K3S_NODE_IP=([^[:space:]]+)$ ]] || fail "invalid node IP state"
  AFTERGLOW_K3S_NODE_IP="${BASH_REMATCH[1]}"
  [[ "${_pin_lines[1]}" =~ ^AFTERGLOW_K3S_PRIMARY_IFACE=([^[:space:]]+)$ ]] || fail "invalid interface state"
  AFTERGLOW_K3S_PRIMARY_IFACE="${BASH_REMATCH[1]}"
  is_ipv4 "${AFTERGLOW_K3S_NODE_IP}" || fail "invalid pinned node IP"
  is_iface "${AFTERGLOW_K3S_PRIMARY_IFACE}" || fail "invalid pinned interface"
else
  [ -e "${YAML_FILE}" ] && fail "YAML exists without a valid environment file"
  command -v curl >/dev/null 2>&1 || fail "curl is unavailable"
  command -v jq >/dev/null 2>&1 || fail "jq is unavailable"

  METADATA_JSON=""
  METADATA_OK=0
  # One budget for all interfaces: a dead first NIC must not delay a working one.
  now
  WAIT_DEADLINE=$((NOW + WAIT_SECONDS))
  while :; do
    while IFS= read -r _iface; do
      _candidate="$(curl --interface "${_iface}" -fsS --connect-timeout 2 --max-time 4 "${METADATA_URL}" 2>/dev/null || true)"
      if [ -n "${_candidate}" ] && jq -e 'type == "object"' >/dev/null 2>&1 <<< "${_candidate}"; then
        METADATA_JSON="${_candidate}"
        METADATA_OK=1
        break 2
      fi
    done < <(physical_ifaces)
    now
    [ "${NOW}" -lt "${WAIT_DEADLINE}" ] || break
    sleep "${POLL_SECONDS}"
  done

  if [ "${METADATA_OK}" -eq 1 ]; then
    _matching_links=()
    while IFS= read -r _line || [ -n "${_line}" ]; do
      _matching_links+=("${_line}")
    done < <(jq -r --arg network_id "${PRIMARY_NETWORK_ID}" \
      '[.networks[]? | select(.network_id == $network_id) | .link] | unique | .[]' <<< "${METADATA_JSON}")
    [ "${#_matching_links[@]}" -eq 1 ] || fail "network_id does not resolve to exactly one link"
    [ -n "${_matching_links[0]}" ] && [ "${_matching_links[0]}" != "null" ] || fail "primary link is empty"
    _matching_macs=()
    while IFS= read -r _line || [ -n "${_line}" ]; do
      _matching_macs+=("${_line}")
    done < <(jq -r --arg link "${_matching_links[0]}" \
      '[.links[]? | select(.id == $link) | .ethernet_mac_address] | map(select(type == "string" and length > 0) | ascii_downcase) | unique | .[]' <<< "${METADATA_JSON}")
    [ "${#_matching_macs[@]}" -eq 1 ] || fail "primary link does not resolve to exactly one MAC"

    _mac_matches=()
    while IFS= read -r _iface; do
      _iface_mac="$(tr '[:upper:]' '[:lower:]' < "${SYS_CLASS_NET_DIR}/${_iface}/address")"
      [ "${_iface_mac}" = "${_matching_macs[0]}" ] && _mac_matches+=("${_iface}")
    done < <(physical_ifaces)
    [ "${#_mac_matches[@]}" -eq 1 ] || fail "primary MAC does not resolve to exactly one interface"
    AFTERGLOW_K3S_PRIMARY_IFACE="${_mac_matches[0]}"
    is_iface "${AFTERGLOW_K3S_PRIMARY_IFACE}" || fail "primary interface name is invalid"

    # Use what is left of the budget, but never less than 60 s.
    now
    if [ "${WAIT_DEADLINE}" -lt $((NOW + 60)) ]; then WAIT_DEADLINE=$((NOW + 60)); fi
    while :; do
      AFTERGLOW_K3S_NODE_IP="$(global_ipv4 "${AFTERGLOW_K3S_PRIMARY_IFACE}" || true)"
      [ -n "${AFTERGLOW_K3S_NODE_IP}" ] && break
      now
      [ "${NOW}" -lt "${WAIT_DEADLINE}" ] || break
      sleep 1
    done
    is_ipv4 "${AFTERGLOW_K3S_NODE_IP}" || fail "primary interface has no unique global IPv4"
  else
    _fallback_candidates=()
    while IFS= read -r _iface; do
      _fallback_ip="$(global_ipv4 "${_iface}" || true)"
      [ -n "${_fallback_ip}" ] && _fallback_candidates+=("${_iface}|${_fallback_ip}")
    done < <(physical_ifaces)
    [ "${#_fallback_candidates[@]}" -eq 1 ] || fail "metadata unavailable and IPv4 fallback is ambiguous"
    AFTERGLOW_K3S_PRIMARY_IFACE="${_fallback_candidates[0]%%|*}"
    AFTERGLOW_K3S_NODE_IP="${_fallback_candidates[0]#*|}"
    is_iface "${AFTERGLOW_K3S_PRIMARY_IFACE}" || fail "fallback interface name is invalid"
    is_ipv4 "${AFTERGLOW_K3S_NODE_IP}" || fail "fallback IP is invalid"
  fi

  _env_tmp="${ENV_FILE}.tmp.$$"
  umask 077
  : > "${_env_tmp}"
  chmod 600 "${_env_tmp}"
  printf 'AFTERGLOW_K3S_NODE_IP=%s\nAFTERGLOW_K3S_PRIMARY_IFACE=%s\n' \
    "${AFTERGLOW_K3S_NODE_IP}" "${AFTERGLOW_K3S_PRIMARY_IFACE}" > "${_env_tmp}"
  chmod 600 "${_env_tmp}"
  mv -f -- "${_env_tmp}" "${ENV_FILE}"
fi

_yaml_tmp="${YAML_FILE}.tmp.$$"
umask 077
: > "${_yaml_tmp}"
chmod 600 "${_yaml_tmp}"
cat > "${_yaml_tmp}" <<EOF
node-ip: "${AFTERGLOW_K3S_NODE_IP}"
flannel-iface: "${AFTERGLOW_K3S_PRIMARY_IFACE}"
__SERVER_YAML__EOF
chmod 600 "${_yaml_tmp}"
mv -f -- "${_yaml_tmp}" "${YAML_FILE}"
flock -u 9

if [ -x "${NIC_HANDLER}" ]; then
  while IFS= read -r _iface; do
    "${NIC_HANDLER}" "${_iface}" || log "NIC replay failed for ${_iface}"
  done < <(physical_ifaces)
fi
""".replace("__PRIMARY_NETWORK_ID__", primary_network_id_q)
        .replace("__RANCHER_DIR__", rancher_dir_q)
        .replace("__SYS_CLASS_NET_DIR__", sys_class_net_dir_q)
        .replace("__METADATA_URL__", metadata_url_q)
        .replace("__WAIT_SECONDS__", str(wait_seconds))
        .replace("__POLL_SECONDS__", str(poll_seconds))
        .replace("__NOW__", _NOW_FUNCTION)
        .replace("__SERVER_YAML__", server_yaml)
    )


def _k3s_pod_route_files(k3s_unit: str, os_type: str) -> list[dict]:
    """Keep Pod-bound traffic on the main table across network reconfiguration.

    K3s still fails closed on a missing rule; the watcher repairs transient loss.
    """
    nm_rule = f"priority {K3S_POD_ROUTE_RULE_PRIORITY} to {K3S_CLUSTER_CIDR} table 254"
    nm_ownership = """
NM_RULE="__NM_RULE__"
own_rule() {
  local profile rules
  . /etc/rancher/k3s/afterglow-primary-network.env || return 1
  [ -n "${AFTERGLOW_K3S_PRIMARY_IFACE:-}" ] || return 1
  profile="$(nmcli -g GENERAL.CON-UUID device show "${AFTERGLOW_K3S_PRIMARY_IFACE}")" || return 1
  [ -n "${profile}" ] && [ "${profile}" != "--" ] || return 1
  rules="$(nmcli -g ipv4.routing-rules connection show uuid "${profile}")" || return 1
  rules="${rules//, /,}"
  if [[ ",${rules}," != *",${NM_RULE},"* ]]; then
    nmcli connection modify uuid "${profile}" +ipv4.routing-rules "${NM_RULE}" >/dev/null || return 1
    nmcli device reapply "${AFTERGLOW_K3S_PRIMARY_IFACE}" >/dev/null || return 1
  fi
}
""".replace("__NM_RULE__", nm_rule) if os_type == OS_TYPE_FCOS else ""
    ownership_check = (
        "own_rule || { echo '[afterglow-k3s-pod-route] "
        "NetworkManager rule ownership failed' >&2; return 1; }"
        if os_type == OS_TYPE_FCOS
        else ""
    )
    if os_type == OS_TYPE_UBUNTU:
        present = f"""present() {{
  ip -4 -details rule show "${{RULE[@]}}" | grep -Fxq -- \
    "$(printf '%s:\\tfrom all to %s lookup main proto kernel' {K3S_POD_ROUTE_RULE_PRIORITY} {K3S_CLUSTER_CIDR})"
}}
legacy() {{
  ip -4 -details rule show "${{RULE[@]}}" | grep -Fxq -- \
    "$(printf '%s:\\tfrom all to %s lookup main proto unspec' {K3S_POD_ROUTE_RULE_PRIORITY} {K3S_CLUSTER_CIDR})"
}}
"""
        migrate = 'if legacy; then ip -4 rule del "${RULE[@]}" protocol unspec || return 1; fi'
        protocol = "protocol kernel"
    else:
        present = 'present() { [ -n "$(ip -4 rule show "${RULE[@]}")" ]; }'
        migrate = ""
        protocol = ""
    script = f"""#!/bin/bash
set -euo pipefail
RULE=(priority {K3S_POD_ROUTE_RULE_PRIORITY} to {K3S_CLUSTER_CIDR} table main)
{nm_ownership}
{present}

ensure() {{
  {ownership_check}
  if ! present; then
    {migrate}
    ip -4 rule add "${{RULE[@]}}" {protocol} || true
  fi
  present || {{ echo "[afterglow-k3s-pod-route] Pod route rule is missing" >&2; return 1; }}
}}

case "${{1:-}}" in
  ensure) ensure ;;
  watch)
    while :; do
      ensure || true
      sleep 5
    done
    ;;
  *) echo "usage: $0 ensure|watch" >&2; exit 2 ;;
esac
"""
    unit = f"""[Unit]
Description=Afterglow K3s Pod reply routing rule

[Service]
Type=exec
ExecStartPre={_K3S_POD_ROUTE_SCRIPT} ensure
ExecStart={_K3S_POD_ROUTE_SCRIPT} watch
Restart=always
RestartSec=5
"""
    dropin = f"""[Unit]
Wants={_K3S_POD_ROUTE_UNIT}
After={_K3S_POD_ROUTE_UNIT}

[Service]
ExecStartPre={_K3S_POD_ROUTE_SCRIPT} ensure
"""
    files = [
        {"path": _K3S_POD_ROUTE_SCRIPT, "content": script, "permissions": "0755"},
        {"path": f"/etc/systemd/system/{_K3S_POD_ROUTE_UNIT}", "content": unit, "permissions": "0644"},
        {
            "path": f"/etc/systemd/system/{k3s_unit}.d/10-afterglow-pod-route.conf",
            "content": dropin,
            "permissions": "0644",
        },
    ]
    return files


def _build_fcos_nic_script() -> str:
    return """#!/bin/bash
set -euo pipefail
IFACE="${1:-}"
[ -n "${IFACE}" ] || exit 0
case "${IFACE}" in
  lo|lo:*|cni*|flannel*|veth*|kube*|dummy*|tunl*) exit 0 ;;
esac
PIN_ENV="/etc/rancher/k3s/afterglow-primary-network.env"
for _second in $(seq 0 300); do
  if [ -r "${PIN_ENV}" ]; then
    . "${PIN_ENV}"
    if [[ "${AFTERGLOW_K3S_PRIMARY_IFACE:-}" =~ ^[A-Za-z0-9_.:-]{1,15}$ ]]; then
      break
    fi
  fi
  [ "${_second}" -lt 300 ] && sleep 1
done
[ -n "${AFTERGLOW_K3S_PRIMARY_IFACE:-}" ] || exit 1
[ "${IFACE}" = "${AFTERGLOW_K3S_PRIMARY_IFACE}" ] && exit 0
LOCK="/run/afterglow-nic.lock"
TARGET="afterglow-${IFACE}"
exec 9>"${LOCK}"
flock -x 9
ACTIVE_PROFILE="$(nmcli -g GENERAL.CONNECTION device show "${IFACE}" 2>/dev/null || true)"
if [ -n "${ACTIVE_PROFILE}" ] && [ "${ACTIVE_PROFILE}" != "--" ] && [ "${ACTIVE_PROFILE}" != "${TARGET}" ]; then
  nmcli connection down "${ACTIVE_PROFILE}" >/dev/null 2>&1 || true
  nmcli connection delete "${ACTIVE_PROFILE}" >/dev/null 2>&1 || true
fi
if ! nmcli connection show "${TARGET}" >/dev/null 2>&1; then
  nmcli connection add type ethernet ifname "${IFACE}" con-name "${TARGET}" >/dev/null
fi
nmcli connection modify "${TARGET}" \
  connection.interface-name "${IFACE}" \
  connection.autoconnect yes \
  connection.autoconnect-priority 100 \
  ipv4.method auto \
  ipv4.never-default yes \
  ipv4.ignore-auto-routes yes \
  ipv4.ignore-auto-dns yes \
  ipv6.method disabled >/dev/null
nmcli connection up "${TARGET}" >/dev/null
"""


def _fcos_nic_unit() -> str:
    return """[Unit]
Description=Afterglow NIC up handler for %i
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/afterglow-nic-up.sh %i
TimeoutStartSec=330s
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
"""


def _fcos_nic_rule() -> str:
    return """SUBSYSTEM=="net", ACTION=="add", KERNEL!="lo", KERNEL!="cni*", KERNEL!="flannel*", KERNEL!="veth*", KERNEL!="kube*", KERNEL!="dummy*", KERNEL!="tunl*", RUN+="/bin/systemctl --no-block start afterglow-nic-up@$name.service"
"""


def _ubuntu_bootstrap_files(k3s_unit: str) -> list[dict]:
    return [
        *_k3s_pod_route_files(k3s_unit, OS_TYPE_UBUNTU),
        {"path": "/opt/k3s/k3s-payload.sh", "permissions": "0640", "content": _K3S_PAYLOAD},
        {"path": "/opt/k3s/ensure-packages.sh", "permissions": "0750", "content": _ENSURE_BOOTSTRAP_PACKAGES},
    ]


def _ignition_file(path: str, content: str, mode: int = 0o644) -> dict:
    """Ignition storage.files 항목 생성 (gzip 압축으로 user_data 크기 절감)."""
    compressed = gzip.compress(content.encode())
    b64 = base64.b64encode(compressed).decode()
    return {
        "path": path,
        "mode": mode,
        "contents": {
            "compression": "gzip",
            "source": f"data:;base64,{b64}",
        },
    }


def _build_server_ignition(
    cluster_name: str,
    k3s_version: str,
    callback_url: str,
    callback_token: str,
    cloud_conf: str,
    plugins: list[dict],
    extra_server_args: list[str],
    extra_write_files: list[dict],
    extra_tls_sans: list[str],
    needs_external_cloud_provider: bool,
    primary_network_id: str,
    ssh_public_key: str = "",
    server_node_name: str = "",
    cluster_init: bool = False,
    join_url: str = "",
    ha_node_token: str = "",
) -> str:
    """FCOS k3s 서버 노드 Ignition JSON 생성."""
    pin_script = _build_k3s_network_pin_script(primary_network_id=primary_network_id, server=True)
    template_vars = dict(
        cluster_name=cluster_name,
        k3s_version=k3s_version,
        callback_url=callback_url,
        callback_token=callback_token,
        cloud_conf=cloud_conf,
        plugins=plugins,
        extra_server_args=extra_server_args,
        extra_tls_sans=extra_tls_sans,
        needs_external_cloud_provider=needs_external_cloud_provider,
        pin_script=pin_script,
    )

    callback_sh = _jinja.get_template("k3s_server_fcos_callback.sh.j2").render(**template_vars)

    # k3s 설치 스크립트 (systemd ExecStart용)
    tls_sans_args = " ".join(f"--tls-san {shlex.quote(san)}" for san in extra_tls_sans)
    cloud_controller_args = ""
    if needs_external_cloud_provider:
        cloud_controller_args = '--disable-cloud-controller --kubelet-arg="cloud-provider=external"'
    extra_args_str = " ".join(shlex.quote(a) for a in extra_server_args) if extra_server_args else ""

    # HA 분기 인자
    if cluster_init:
        ha_args = "--cluster-init"
    elif join_url and ha_node_token:
        ha_args = f"--server {shlex.quote(join_url)} --token {shlex.quote(ha_node_token)}"
    else:
        ha_args = ""

    node_name = server_node_name or f"{cluster_name}-server"
    install_script = f"""#!/bin/bash
set -euo pipefail
fail() {{ /bin/bash {_BOOTSTRAP_FAILURE_REPORTER} "$1" || true; exit 1; }}
/bin/bash /opt/k3s/pin-primary-network.sh || fail network_pin
# The limit is below the unit's own, so that a hung install is still reported.
timeout -k 10s 15m /bin/bash <<'K3S_INSTALL' || fail k3s_install
set -euo pipefail
. /etc/rancher/k3s/afterglow-primary-network.env
SERVER_IP="${{AFTERGLOW_K3S_NODE_IP}}"
. /opt/k3s/k3s-payload.sh
prepare_k3s_payload {shlex.quote(k3s_version)}
curl -sfL https://get.k3s.io | \
  INSTALL_K3S_VERSION={shlex.quote(k3s_version)} \
  INSTALL_K3S_SKIP_SELINUX_RPM=true \
  sh -s - server \
    --tls-san "${{SERVER_IP}}" \
    {tls_sans_args} \
    --write-kubeconfig-mode 644 \
    {ha_args} \
    {cloud_controller_args} \
    {extra_args_str} \
    --node-name={shlex.quote(node_name)}
K3S_INSTALL
nohup /bin/bash /opt/k3s/callback.sh > /var/log/k3s-callback.log 2>&1 &
"""

    install_unit = f"""[Unit]
Description=K3s Server Install - {cluster_name}
After=network-online.target
Wants=network-online.target
ConditionPathExists=!/etc/rancher/k3s/k3s.yaml
# A reported failure used up the callback token; a reboot must not report again.
ConditionPathExists=!/opt/k3s/bootstrap-failure-reported

[Service]
Type=oneshot
# Network pin (about 4 min) + install (15 min) + failure report (about 5 min).
TimeoutStartSec=26min
RemainAfterExit=yes
ExecStart=/bin/bash /opt/k3s/install.sh
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
"""

    files: list[dict] = []

    if cloud_conf:
        files.append(_ignition_file("/etc/kubernetes/cloud.conf", cloud_conf, mode=0o600))

    for plugin in plugins:
        files.append(_ignition_file(f"/opt/k3s/{plugin['name']}-manifests.yaml", plugin["content"], mode=0o644))

    for wf in extra_write_files:
        mode = int(wf.get("permissions", "0644"), 8)
        files.append(_ignition_file(wf["path"], wf["content"], mode=mode))
    for wf in _k3s_pod_route_files("k3s.service", OS_TYPE_FCOS):
        files.append(_ignition_file(wf["path"], wf["content"], mode=int(wf["permissions"], 8)))

    files.extend(
        [
            _ignition_file("/opt/k3s/k3s-payload.sh", _K3S_PAYLOAD, mode=0o640),
            _ignition_file("/opt/k3s/pin-primary-network.sh", pin_script, mode=0o750),
            _ignition_file("/usr/local/sbin/afterglow-nic-up.sh", _build_fcos_nic_script(), mode=0o750),
            _ignition_file(
                "/etc/systemd/system/afterglow-nic-up@.service",
                _fcos_nic_unit(),
                mode=0o644,
            ),
            _ignition_file("/etc/udev/rules.d/99-afterglow-nic.rules", _fcos_nic_rule(), mode=0o644),
        ]
    )

    files.append(_ignition_file("/opt/k3s/callback.sh", callback_sh, mode=0o750))
    files.append(
        _ignition_file(
            _BOOTSTRAP_FAILURE_REPORTER,
            _build_bootstrap_failure_reporter(callback_url, callback_token),
            mode=0o750,
        )
    )
    files.append(_ignition_file("/opt/k3s/install.sh", install_script, mode=0o750))
    files.append(_ignition_file("/etc/systemd/system/k3s-install.service", install_unit, mode=0o644))

    ignition = {
        "ignition": {"version": "3.4.0"},
        "storage": {"files": files},
        "systemd": {
            "units": [
                {"name": "k3s-install.service", "enabled": True},
            ]
        },
    }
    if ssh_public_key:
        ignition["passwd"] = {"users": [{"name": "core", "sshAuthorizedKeys": [ssh_public_key]}]}
    return json.dumps(ignition)


def _build_agent_ignition(
    cluster_name: str,
    k3s_version: str,
    server_ip: str,
    node_token: str,
    ssh_public_key: str,
    extra_agent_args: list[str],
    primary_network_id: str,
    gpu_bootstrap: str = "",
) -> str:
    """FCOS k3s 에이전트 노드 Ignition JSON 생성."""
    template_vars = dict(
        cluster_name=cluster_name,
        k3s_version=k3s_version,
        server_ip=server_ip,
        node_token=node_token,
        extra_agent_args=extra_agent_args,
        gpu_bootstrap=gpu_bootstrap,
    )
    join_sh = _jinja.get_template("k3s_agent_fcos_join.sh.j2").render(**template_vars)

    join_unit = f"""[Unit]
Description=K3s Agent Join - {cluster_name}
After=network-online.target
Wants=network-online.target
ConditionPathExists=!/etc/systemd/system/k3s-agent.service

[Service]
Type=oneshot
TimeoutStartSec=35min
ExecStart=/bin/bash /opt/k3s/agent-join.sh
Restart=on-failure
RestartSec=120
StartLimitIntervalSec=14400
StartLimitBurst=20
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
"""
    pin_script = _build_k3s_network_pin_script(primary_network_id=primary_network_id, server=False)
    files: list[dict] = [
        _ignition_file("/opt/k3s/pin-primary-network.sh", pin_script, mode=0o750),
        _ignition_file("/opt/k3s/agent-join.sh", join_sh, mode=0o750),
        _ignition_file("/opt/k3s/k3s-payload.sh", _K3S_PAYLOAD, mode=0o640),
        _ignition_file("/usr/local/sbin/afterglow-nic-up.sh", _build_fcos_nic_script(), mode=0o750),
        _ignition_file(
            "/etc/systemd/system/afterglow-nic-up@.service",
            _fcos_nic_unit(),
            mode=0o644,
        ),
        _ignition_file("/etc/udev/rules.d/99-afterglow-nic.rules", _fcos_nic_rule(), mode=0o644),
        _ignition_file("/etc/systemd/system/k3s-agent-join.service", join_unit, mode=0o644),
        *(
            _ignition_file(wf["path"], wf["content"], mode=int(wf["permissions"], 8))
            for wf in _k3s_pod_route_files("k3s-agent.service", OS_TYPE_FCOS)
        ),
    ]

    passwd: dict = {}
    if ssh_public_key:
        passwd = {"users": [{"name": "core", "sshAuthorizedKeys": [ssh_public_key]}]}

    ignition: dict = {
        "ignition": {"version": "3.4.0"},
        "storage": {"files": files},
        "systemd": {
            "units": [
                {"name": "k3s-agent-join.service", "enabled": True},
            ]
        },
    }
    if passwd:
        ignition["passwd"] = passwd

    return json.dumps(ignition)


def generate_server_userdata(
    cluster_name: str,
    k3s_version: str,
    callback_url: str,
    callback_token: str,
    *,
    primary_network_id: str,
    ssh_public_key: str | None = None,
    cloud_conf: str | None = None,
    plugin_manifests: list[dict] | None = None,  # [{"name": "occm", "content": "..."}]
    extra_server_args: list[str] | None = None,
    extra_write_files: list[dict] | None = None,
    extra_tls_sans: list[str] | None = None,
    needs_external_cloud_provider: bool = False,
    os_type: str = OS_TYPE_UBUNTU,
    server_node_name: str | None = None,
    barbican_kms_enabled: bool = False,
    # HA 멀티 마스터 파라미터
    cluster_init: bool = False,  # server#1: --cluster-init (embedded etcd)
    join_url: str | None = None,  # server#2/3: --server <url>
    ha_node_token: str | None = None,  # server#2/3 조인 토큰
    # 하위호환 파라미터 (deprecated — 레지스트리 우회 시에만 사용)
    occm_enabled: bool = False,
    occm_manifests: str | None = None,
) -> UserdataResult:
    """k3s 서버 노드 userdata를 렌더링하여 UserdataResult 반환.

    Ubuntu: cloud-init YAML → gzip+base64 인코딩, config_drive=False
    FCOS  : Ignition JSON → raw (gzip 안 함), config_drive=True

    신규 호출자는 plugin_manifests / extra_server_args / cloud_conf를 직접 전달할 것.
    occm_enabled + occm_manifests는 하위호환용으로만 유지.
    """
    # 하위호환: 구 occm_enabled 파라미터 지원
    if occm_enabled and occm_manifests and not plugin_manifests:
        plugin_manifests = [{"name": "occm", "content": occm_manifests}]
        needs_external_cloud_provider = True
    primary_network_id = _validate_pin_input("primary_network_id", primary_network_id)
    pin_script = _build_k3s_network_pin_script(primary_network_id=primary_network_id, server=True)
    ssh_public_key = normalize_ssh_public_key(ssh_public_key) if ssh_public_key else ""

    if os_type == OS_TYPE_FCOS:
        ign_str = _build_server_ignition(
            cluster_name=cluster_name,
            k3s_version=k3s_version,
            callback_url=callback_url,
            callback_token=callback_token,
            cloud_conf=cloud_conf or "",
            plugins=plugin_manifests or [],
            extra_server_args=extra_server_args or [],
            extra_write_files=extra_write_files or [],
            extra_tls_sans=extra_tls_sans or [],
            needs_external_cloud_provider=needs_external_cloud_provider,
            primary_network_id=primary_network_id,
            ssh_public_key=ssh_public_key,
            server_node_name=server_node_name or "",
            cluster_init=cluster_init,
            join_url=join_url or "",
            ha_node_token=ha_node_token or "",
        )
        # Ignition JSON 유효성 간단 확인
        json.loads(ign_str)
        verify_no_service_password(ign_str)
        # Nova API는 user_data를 base64 디코딩 후 config drive에 기록.
        # raw JSON을 그대로 보내면 base64 디코딩 시 바이너리 garbage가 되므로
        # 반드시 base64 인코딩하여 전달해야 한다.
        encoded = base64.b64encode(ign_str.encode()).decode()
        return UserdataResult(data=encoded, config_drive=True)

    # Ubuntu (기본)
    template_vars = dict(
        ssh_public_key=ssh_public_key,
        cluster_name=cluster_name,
        k3s_version=k3s_version,
        callback_url=callback_url,
        pin_script=pin_script,
        callback_token=callback_token,
        cloud_conf=cloud_conf or "",
        plugins=plugin_manifests or [],
        extra_server_args=extra_server_args or [],
        extra_write_files=extra_write_files or [],
        extra_tls_sans=extra_tls_sans or [],
        needs_external_cloud_provider=needs_external_cloud_provider,
        server_node_name=server_node_name or f"{cluster_name}-server",
        barbican_kms_enabled=barbican_kms_enabled,
        cluster_init=cluster_init,
        join_url=join_url or "",
        ha_node_token=ha_node_token or "",
        bootstrap_files=[
            *_ubuntu_bootstrap_files("k3s.service"),
            {
                "path": _BOOTSTRAP_FAILURE_REPORTER,
                "permissions": "0750",
                "content": _build_bootstrap_failure_reporter(callback_url, callback_token),
            },
        ],
    )
    yaml_str = _jinja.get_template("k3s_server.yaml.j2").render(**template_vars)
    verify_no_service_password(yaml_str)
    encoded = base64.b64encode(gzip.compress(yaml_str.encode())).decode()
    return UserdataResult(data=encoded, config_drive=False)


def generate_agent_userdata(
    cluster_name: str,
    k3s_version: str,
    server_ip: str,
    node_token: str,
    ssh_public_key: str | None = None,
    *,
    primary_network_id: str,
    extra_agent_args: list[str] | None = None,
    os_type: str = OS_TYPE_UBUNTU,
    gpu_required: bool = False,
    # 하위호환 파라미터 (deprecated)
    occm_enabled: bool = False,
) -> UserdataResult:
    """k3s 에이전트 노드 userdata를 렌더링하여 UserdataResult 반환."""
    if not node_token:
        raise ValueError("node_token이 비어있습니다. 서버 콜백에서 토큰이 전달되지 않았습니다.")
    primary_network_id = _validate_pin_input("primary_network_id", primary_network_id)
    pin_script = _build_k3s_network_pin_script(primary_network_id=primary_network_id, server=False)

    if ssh_public_key:
        ssh_public_key = normalize_ssh_public_key(ssh_public_key)

    # 하위호환: occm_enabled → cloud-provider=external
    agent_args = list(extra_agent_args or [])
    if occm_enabled and "--kubelet-arg=cloud-provider=external" not in agent_args:
        agent_args.append("--kubelet-arg=cloud-provider=external")
    gpu_bootstrap = ""
    if gpu_required:
        from drover.services import gpu

        agent_args = gpu.agent_args(agent_args)
        gpu_bootstrap = gpu.bootstrap_script(os_type)

    if os_type == OS_TYPE_FCOS:
        ign_str = _build_agent_ignition(
            cluster_name=cluster_name,
            k3s_version=k3s_version,
            server_ip=server_ip,
            primary_network_id=primary_network_id,
            node_token=node_token,
            ssh_public_key=ssh_public_key or "",
            extra_agent_args=agent_args,
            gpu_bootstrap=gpu_bootstrap,
        )
        json.loads(ign_str)
        verify_no_service_password(ign_str)
        encoded = base64.b64encode(ign_str.encode()).decode()
        return UserdataResult(data=encoded, config_drive=True)

    # Ubuntu (기본)
    template_vars = dict(
        cluster_name=cluster_name,
        k3s_version=k3s_version,
        pin_script=pin_script,
        server_ip=server_ip,
        node_token=node_token,
        ssh_public_key=ssh_public_key or "",
        extra_agent_args=agent_args,
        gpu_bootstrap=gpu_bootstrap,
        bootstrap_files=_ubuntu_bootstrap_files("k3s-agent.service"),
    )
    yaml_str = _jinja.get_template("k3s_agent.yaml.j2").render(**template_vars)
    verify_no_service_password(yaml_str)
    return UserdataResult(data=base64.b64encode(gzip.compress(yaml_str.encode())).decode(), config_drive=False)
