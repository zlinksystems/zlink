#!/usr/bin/env bash
# Sourced from run_cross_language_smoke.sh.

check_login_queue_dispatches() {
  "${PYTHON_BIN[@]}" - "${ZLINK_LOGIN_QUEUE_DIR}/handlers.events" <<'PYTHON'
from pathlib import Path
import sys

expected = {"held": "object-server", "second": "object-client",
            "third": "object-client", "ticket-owner": "object-client"}
active = set()
finished = set()
peak = 0
for line in Path(sys.argv[1]).read_text().splitlines():
    event, node, login = line.split("|")
    if node != expected.get(login):
        sys.exit(f"Unexpected handler dispatch: {line}")
    if event == "enter" and login not in active | finished:
        active.add(login)
        peak = max(peak, len(active))
        if peak > 1:
            sys.exit(f"Authentication handlers overlapped: {sorted(active)}")
    elif event == "leave" and login in active:
        active.remove(login)
        finished.add(login)
    else:
        sys.exit(f"Unexpected handler lifecycle: {line}")
if active or finished != expected.keys() or peak != 1:
    sys.exit(f"Incomplete handlers: active={active}, finished={finished}, peak={peak}")
print("Handler peak=1; all three connectors and the ticket owner entered; replay did not enter")
for name in ("second", "third"):
    events = [line.split("|", 1)[1] for line in
              Path(sys.argv[1]).with_name(f"{name}.callbacks").read_text().splitlines()]
    if not events or events[0] != "OnAdmissionQueued" or "OnAdmissionPosition" not in events[1:]:
        sys.exit(f"Unexpected admission callback order for {name}: {events}")
    for row in Path(sys.argv[1]).with_name(f"{name}.position").read_text().splitlines():
        position, wait_ms = map(int, row.split("|"))
        if position < 1 or wait_ms < 0:
            sys.exit(f"Invalid admission position for {name}: {row}")
print("OnAdmissionQueued precedes OnAdmissionPosition for second and third")
PYTHON
}

run_login_queue_cell() {
  local spot="$1" stream="$2" connector="$3" etcd_endpoints="$4"
  local etcd_ns="cross-login-queue-${RUN_DIR##*/}-${spot}-${stream}-${connector}"
  local RUN_DIR="${ZLINK_LOGIN_QUEUE_DIR}"
  local mesh_a mesh_b stream_a stream_b pid_a pid_b connector_pid
  read -r mesh_a mesh_b stream_a stream_b <<<"$(free_port 4)"
  [[ -n "${stream_b}" ]] || return 1
  local endpoint_a="ws://127.0.0.1:${stream_a}" endpoint_b="ws://127.0.0.1:${stream_b}"
  local clock_endpoint="${etcd_endpoints%%,*}"
  start_etcd_clock login-queue-clock "${clock_endpoint}" "${etcd_ns}" || return
  local common=(--mesh-name cross.login-admission-queue --etcd-endpoints "${etcd_endpoints}"
    --etcd-namespace "${etcd_ns}")
  local launch
  for launch in "${spot}:object-server:${mesh_a}:${stream_a}" "${stream}:object-client:${mesh_b}:${stream_b}"; do
    local language role mesh_port stream_port
    IFS=: read -r language role mesh_port stream_port <<<"${launch}"
    if [[ "${language}" == dotnet ]]; then
      ZLINK_LOGIN_QUEUE_ROLE="${role}" start_login_dotnet_host "${role}" login-admission-queue-server "${common[@]}" \
        --bind-endpoint "tcp://127.0.0.1:${mesh_port}" --stream-endpoint "ws://127.0.0.1:${stream_port}" || return
    else
      ZLINK_LOGIN_QUEUE_ROLE="${role}" "start_${language}" "${role}" login-admission-queue-server "${common[@]}" \
      --bind-endpoint "tcp://127.0.0.1:${mesh_port}" \
      --stream-endpoint "ws://127.0.0.1:${stream_port}" || return
    fi
  done
  pid_a="${PIDS[-2]}"
  pid_b="${PIDS[-1]}"
  wait_for_ready "${RUN_DIR}/object-server.ready" 60 "${pid_a}" || return
  wait_for_ready "${RUN_DIR}/object-client.ready" 60 "${pid_b}" || return
  if [[ "${connector}" == dotnet ]]; then
    start_login_dotnet_host queue-connector login-admission-queue-connector \
      --stream-endpoint "${endpoint_a}" --peer-stream-endpoint "${endpoint_b}" || return
  else
    "start_${connector}" queue-connector login-admission-queue-connector \
      --stream-endpoint "${endpoint_a}" --peer-stream-endpoint "${endpoint_b}" || return
  fi
  connector_pid="${PIDS[-1]}"
  wait_for_ready "${ZLINK_LOGIN_QUEUE_DIR}/second.position" 60 "${connector_pid}" || return
  wait_for_ready "${ZLINK_LOGIN_QUEUE_DIR}/third.position" 60 "${connector_pid}" || return
  touch "${ZLINK_LOGIN_QUEUE_DIR}/release" || return
  local result=0
  wait "${connector_pid}" || result=$?
  unset 'PIDS[-1]'
  if (( result != 0 )); then return "${result}"; fi

  start_node queue-ticket-probe login-admission-queue-wire --stream-endpoint "${endpoint_b}" || return
  wait "${PIDS[-1]}" || result=$?
  unset 'PIDS[-1]'
  if (( result != 0 )); then return "${result}"; fi
  wait_for_line "${ZLINK_LOGIN_QUEUE_DIR}/handlers.events" 'leave|object-client|ticket-owner' || return
  check_login_queue_dispatches
}

stage_login_admission_queue() {
  export ZLINK_LOGIN_QUEUE_PACKET=Login
  local fixture="${REPO_ROOT}/framework/runtime/conformance/login-admission-queue-v1.json"
  ZLINK_LOGIN_QUEUE_KEY="$("${PYTHON_BIN[@]}" -c \
    'import json,sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["ticketVectors"][0]["given"]["keyBase64Url"])' \
    "${fixture}")" || return
  export ZLINK_LOGIN_QUEUE_KEY
  export ZLINK_LOGIN_QUEUE_LOCAL_LIMIT=8 ZLINK_LOGIN_QUEUE_GLOBAL_LIMIT=1
  export ZLINK_LOGIN_QUEUE_TIMEOUT_MS=30000
  local etcd_endpoints="${ZLINK_ETCD_TEST_ENDPOINT:-}" result=0 ran=0 spot stream connector server label cell log pid
  if [[ -z "${etcd_endpoints}" ]]; then
    start_etcd_container login-queue-etcd || return
    etcd_endpoints="${ETCD_ENDPOINT}"
  fi
  while read -r spot stream connector; do
    local cell="${spot} ${stream} ${connector}"
    if [[ -n "${ZLINK_LOGIN_QUEUE_CELLS:-}" ]] \
      && [[ $'\n'"${ZLINK_LOGIN_QUEUE_CELLS}"$'\n' != *$'\n'"${cell}"$'\n'* ]]; then
      continue
    fi
    ran=$((ran + 1))
    server="${spot}"
    if [[ "${spot}" != "${stream}" ]]; then server="${spot}+${stream}"; fi
    export ZLINK_LOGIN_QUEUE_DIR="${RUN_DIR}/login-admission-queue-${server}-${connector}"
    mkdir "${ZLINK_LOGIN_QUEUE_DIR}" || return
    if run_login_queue_cell "${spot}" "${stream}" "${connector}" "${etcd_endpoints}"; then
      label=PASS
    else
      label=FAIL
      result=1
      ZLINK_CPP_CROSS_KEEP_RUN_DIR=1
      for log in "${ZLINK_LOGIN_QUEUE_DIR}"/*.log; do
        [[ -f "${log}" ]] || continue
        echo "--- first failure log: ${log} ---" >&2
        sed -n '1,100p' "${log}" >&2
      done
    fi
    echo "${label} login-admission-queue ${server} ${connector} ${ZLINK_LOGIN_QUEUE_DIR}"
    touch "${ZLINK_LOGIN_QUEUE_DIR}/release"       "${ZLINK_LOGIN_QUEUE_DIR}/object-server.stop" "${ZLINK_LOGIN_QUEUE_DIR}/object-client.stop"
    stop_all keep-etcd
    for pid in "${ETCD_CLOCK_PIDS[@]}"; do
      kill "${pid}" >/dev/null 2>&1 || true
    done
    for pid in "${ETCD_CLOCK_PIDS[@]}"; do
      wait "${pid}" >/dev/null 2>&1 || true
    done
    ETCD_CLOCK_PIDS=()
  done <<'MATRIX'
java java java
java java node
node node java
node node node
java node node
node java java
dotnet dotnet dotnet
dotnet dotnet java
dotnet dotnet node
java java dotnet
node node dotnet
dotnet java java
java dotnet dotnet
dotnet node node
node dotnet dotnet
cpp cpp cpp
cpp cpp dotnet
cpp cpp java
cpp cpp node
dotnet dotnet cpp
java java cpp
node node cpp
cpp dotnet dotnet
cpp java java
cpp node node
dotnet cpp cpp
java cpp cpp
node cpp cpp
MATRIX
  if ((ran == 0)); then
    echo "No login-admission-queue cell matched ZLINK_LOGIN_QUEUE_CELLS" >&2
    return 1
  fi
  return "${result}"
}
