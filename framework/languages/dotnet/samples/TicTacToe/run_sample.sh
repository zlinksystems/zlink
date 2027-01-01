#!/usr/bin/env bash
set -euo pipefail
umask 077

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../redis-common.sh"
source "${SCRIPT_DIR}/../location-common.sh"
RUN_DIR="$(mktemp -d)"
RUN_ID="$(basename "${RUN_DIR}")-$$-${RANDOM}"
LOG_DIR="${RUN_DIR}/logs"
SAMPLE_LOG_DIR="${RUN_DIR}/sample-logs"
TICTACTOE_LOG_DIR="${SAMPLE_LOG_DIR}"
mkdir -p "${LOG_DIR}" "${TICTACTOE_LOG_DIR}"

PIDS=()
RUN_SUCCEEDED=0

cleanup() {
  local cleanup_status=0
  find "${RUN_DIR}" -type f -name "*.json" -delete 2>/dev/null || true
  zlink_sample_stop_processes "${PIDS[@]}"
  zlink_location_remove_by_id "${LOCATION_OUTPUT%% *}" || cleanup_status=$?
  zlink_sample_copy_evidence "${RUN_DIR}" "TicTacToe"
  if [[ "${RUN_SUCCEEDED}" == "1" ]]; then
    rm -rf "${RUN_DIR}"
  else
    echo "runDir=${RUN_DIR}"
  fi
  return "${cleanup_status}"

}
LOCATION_OUTPUT=""
trap zlink_sample_exit_trap EXIT
LOCATION_OUTPUT="$(zlink_location_start_scoped dotnet-tictactoe)" || exit $?
read -r _ ZLINK_LOCATION_ENDPOINT ZLINK_LOCATION_NAMESPACE <<<"${LOCATION_OUTPUT}" || exit $?

read -r -a PORTS <<<"$(zlink_sample_pick_ports 10)"

API_A_BIND_URL="http://127.0.0.1:${PORTS[0]}"
API_B_BIND_URL="http://127.0.0.1:${PORTS[1]}"
API_A_PUBLIC_URL="${API_A_BIND_URL}"
API_B_PUBLIC_URL="${API_B_BIND_URL}"
API_A_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[2]}"
API_B_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[3]}"
PLAY_A_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[4]}"
PLAY_B_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[5]}"
PLAY_A_ENDPOINT="tcp://127.0.0.1:${PORTS[6]}"
PLAY_B_ENDPOINT="tcp://127.0.0.1:${PORTS[7]}"
API_A_CHANNEL_ENDPOINT="tcp://127.0.0.1:${PORTS[8]}"
API_B_CHANNEL_ENDPOINT="tcp://127.0.0.1:${PORTS[9]}"
API_A_CONFIG_FILE="${RUN_DIR}/appsettings.api-a.json"
API_B_CONFIG_FILE="${RUN_DIR}/appsettings.api-b.json"
PLAY_A_CONFIG_FILE="${RUN_DIR}/appsettings.play-a.json"
PLAY_B_CONFIG_FILE="${RUN_DIR}/appsettings.play-b.json"
CLIENT_CONFIG_FILE="${RUN_DIR}/appsettings.client.json"

if ! command -v docker >/dev/null 2>&1; then
  echo "Docker is required to run the TicTacToe sample." >&2
  exit 1
fi

cat >"$API_A_CONFIG_FILE" <<EOF
{"Sample":{"InstanceName":"api-a","ApiBindUrl":"${API_A_BIND_URL}","MeshEndpoint":"${API_A_MESH_ENDPOINT}","PeerMeshEndpoints":["${PLAY_A_MESH_ENDPOINT}","${PLAY_B_MESH_ENDPOINT}"],"ApiChannelListenEndpoint":"${API_A_CHANNEL_ENDPOINT}","PlayEndpoints":["${PLAY_A_ENDPOINT}","${PLAY_B_ENDPOINT}"],"LocationEndpoint":"${ZLINK_LOCATION_ENDPOINT}","LocationNamespace":"${ZLINK_LOCATION_NAMESPACE}","LogDirectory":"${SAMPLE_LOG_DIR}"}}
EOF
cat >"$API_B_CONFIG_FILE" <<EOF
{"Sample":{"InstanceName":"api-b","ApiBindUrl":"${API_B_BIND_URL}","MeshEndpoint":"${API_B_MESH_ENDPOINT}","PeerMeshEndpoints":["${PLAY_A_MESH_ENDPOINT}","${PLAY_B_MESH_ENDPOINT}"],"ApiChannelListenEndpoint":"${API_B_CHANNEL_ENDPOINT}","PlayEndpoints":["${PLAY_A_ENDPOINT}","${PLAY_B_ENDPOINT}"],"LocationEndpoint":"${ZLINK_LOCATION_ENDPOINT}","LocationNamespace":"${ZLINK_LOCATION_NAMESPACE}","LogDirectory":"${SAMPLE_LOG_DIR}"}}
EOF
cat >"$PLAY_A_CONFIG_FILE" <<EOF
{"Sample":{"InstanceName":"play-a","MeshEndpoint":"${PLAY_A_MESH_ENDPOINT}","PeerMeshEndpoints":[],"ApiChannelPeerEndpoints":["${API_A_CHANNEL_ENDPOINT}","${API_B_CHANNEL_ENDPOINT}"],"PlayEndpoint":"${PLAY_A_ENDPOINT}","PlayEndpoints":["${PLAY_A_ENDPOINT}","${PLAY_B_ENDPOINT}"],"LocationEndpoint":"${ZLINK_LOCATION_ENDPOINT}","LocationNamespace":"${ZLINK_LOCATION_NAMESPACE}","LogDirectory":"${SAMPLE_LOG_DIR}"}}
EOF
cat >"$PLAY_B_CONFIG_FILE" <<EOF
{"Sample":{"InstanceName":"play-b","MeshEndpoint":"${PLAY_B_MESH_ENDPOINT}","PeerMeshEndpoints":["${PLAY_A_MESH_ENDPOINT}"],"ApiChannelPeerEndpoints":["${API_A_CHANNEL_ENDPOINT}","${API_B_CHANNEL_ENDPOINT}"],"PlayEndpoint":"${PLAY_B_ENDPOINT}","PlayEndpoints":["${PLAY_A_ENDPOINT}","${PLAY_B_ENDPOINT}"],"LocationEndpoint":"${ZLINK_LOCATION_ENDPOINT}","LocationNamespace":"${ZLINK_LOCATION_NAMESPACE}","LogDirectory":"${SAMPLE_LOG_DIR}"}}
EOF
cat >"$CLIENT_CONFIG_FILE" <<EOF
{"Sample":{"ApiPublicUrls":["${API_A_PUBLIC_URL}"],"LifecycleCompletionFile":"${RUN_DIR}/lifecycle-complete","LogDirectory":"${SAMPLE_LOG_DIR}"}}
EOF

endpoint_host() {
  local endpoint="$1"
  endpoint="${endpoint#tcp://}"
  endpoint="${endpoint#http://}"
  echo "${endpoint%:*}"
}

endpoint_port() {
  local endpoint="$1"
  endpoint="${endpoint#tcp://}"
  endpoint="${endpoint#http://}"
  echo "${endpoint##*:}"
}

wait_port() {
  local name="$1"
  local endpoint="$2"
  local host
  local port
  host="$(endpoint_host "${endpoint}")"
  port="$(endpoint_port "${endpoint}")"
  for _ in $(seq 1 300); do
    if (echo >"/dev/tcp/${host}/${port}") >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for ${name} at ${endpoint}" >&2
  return 1
}

log_count() {
  local evidence="$1"
  shift
  { grep -Fh -- "${evidence}" "$@" 2>/dev/null || true; } | wc -l | tr -d '[:space:]'
}

wait_log_count() {
  local expected="$1" evidence="$2"
  shift 2
  for _ in $(seq 1 300); do
    if [[ "$(log_count "${evidence}" "$@")" == "${expected}" ]]; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for ${expected} '${evidence}'" >&2
  return 1
}

start_server() {
  local name="$1"
  local assembly="$2"
  local config_file="$3"
  dotnet "${assembly}" --config "${config_file}" >"${LOG_DIR}/${name}.log" 2>&1 &
  PIDS+=("$!")
}

dotnet build "${SCRIPT_DIR}/TicTacToe.sln" --maxcpucount:1


start_server play-a "${SCRIPT_DIR}/Server/Play/bin/Debug/net8.0/TicTacToe.Server.Play.dll" "${PLAY_A_CONFIG_FILE}"
wait_port play-a-stream "${PLAY_A_ENDPOINT}"
wait_port play-a-mesh "${PLAY_A_MESH_ENDPOINT}"

start_server play-b "${SCRIPT_DIR}/Server/Play/bin/Debug/net8.0/TicTacToe.Server.Play.dll" "${PLAY_B_CONFIG_FILE}"
wait_port play-b-stream "${PLAY_B_ENDPOINT}"
wait_port play-b-mesh "${PLAY_B_MESH_ENDPOINT}"

start_server api-a "${SCRIPT_DIR}/Server/Api/bin/Debug/net8.0/TicTacToe.Server.Api.dll" "${API_A_CONFIG_FILE}"
wait_port api-a-http "${API_A_BIND_URL}"
wait_port api-a-mesh "${API_A_MESH_ENDPOINT}"
wait_port api-a-channel "${API_A_CHANNEL_ENDPOINT}"

start_server api-b "${SCRIPT_DIR}/Server/Api/bin/Debug/net8.0/TicTacToe.Server.Api.dll" "${API_B_CONFIG_FILE}"
wait_port api-b-http "${API_B_BIND_URL}"
wait_port api-b-mesh "${API_B_MESH_ENDPOINT}"
wait_port api-b-channel "${API_B_CHANNEL_ENDPOINT}"

wait_log_count 1 "tictactoe-ready kind=peer-route node=play-a peer=play-b" "${LOG_DIR}/play-a.log"
wait_log_count 1 "tictactoe-ready kind=peer-route node=play-b peer=play-a" "${LOG_DIR}/play-b.log"
wait_log_count 1 "tictactoe-ready kind=http node=api-a" "${LOG_DIR}/api-a.log"
wait_log_count 1 "tictactoe-ready kind=http node=api-b" "${LOG_DIR}/api-b.log"
wait_log_count 1 "tictactoe-ready kind=spot-route node=api-a mesh=tictactoe" "${LOG_DIR}/api-a.log"
wait_log_count 1 "tictactoe-ready kind=spot-route node=api-b mesh=tictactoe" "${LOG_DIR}/api-b.log"

start_server client "${SCRIPT_DIR}/Client/bin/Debug/net8.0/TicTacToe.Client.dll" "${CLIENT_CONFIG_FILE}"
client_pid=$!
wait_log_count 1 "observer-connected endpoint=${PLAY_B_ENDPOINT}" "${LOG_DIR}/client.log"
wait_log_count 1 "observer-subscription=verified subscribed=true" "${LOG_DIR}/client.log"
wait_log_count 1 "observer-win-milestone=verified actor=player-x wins=100" "${LOG_DIR}/client.log"
wait_log_count 1 "reconnected-game-state=verified actor=player-x room=" "${LOG_DIR}/client.log"
wait_log_count 1 "tictactoe-lifecycle actor-bound actor=player-x" "${LOG_DIR}"/play-*.log
wait_log_count 1 "tictactoe-lifecycle leave-completed actor=player-x" "${LOG_DIR}"/play-*.log
wait_log_count 1 "tictactoe-lifecycle leave-completed actor=player-o" "${LOG_DIR}"/play-*.log
wait_log_count 1 "tictactoe-lifecycle actor-destroy-complete actor=player-x" "${LOG_DIR}"/play-*.log
wait_log_count 1 "tictactoe-lifecycle actor-destroy-complete actor=player-o" "${LOG_DIR}"/play-*.log
touch "${RUN_DIR}/lifecycle-complete"
wait "${client_pid}"
unset 'PIDS[-1]'
wait_log_count 1 "tictactoe=completed" "${LOG_DIR}/client.log"
wait_log_count 0 "tictactoe-lifecycle actor-destroy-complete actor=observer" "${LOG_DIR}"/play-*.log
if grep -R -q "dispatch-error" "${LOG_DIR}"; then
  echo "Unexpected dispatch-error in TicTacToe sample logs." >&2
  grep -R -n "dispatch-error" "${LOG_DIR}" >&2 || true
  exit 1
fi
RUN_SUCCEEDED=1
echo "tictactoe-placement=completed"
