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
GAMEQUEST_LOG_DIR="${SAMPLE_LOG_DIR}"
mkdir -p "${LOG_DIR}" "${SAMPLE_LOG_DIR}"

PIDS=()
declare -A SERVER_PIDS=()
REDIS_CONTAINER=""
RUN_SUCCEEDED=0
WAIT_ATTEMPTS=300

cleanup() {
  local cleanup_status=0
  find "${RUN_DIR}" -type f -name "*.json" -delete 2>/dev/null || true
  zlink_sample_stop_processes "${PIDS[@]}"
  zlink_location_remove_by_id "${LOCATION_CONTAINER:-}" || cleanup_status=$?
  if [[ -n "${REDIS_CONTAINER}" ]]; then
    zlink_redis_remove_by_id "${REDIS_CONTAINER}" || cleanup_status=$?
  fi
  zlink_sample_copy_evidence "${RUN_DIR}" "GameQuest" || true
  if [[ "${RUN_SUCCEEDED}" == "1" ]]; then
    rm -rf "${RUN_DIR}"
  else
    echo "runDir=${RUN_DIR}"
  fi
  return "${cleanup_status}"

}
trap zlink_sample_exit_trap EXIT
LOCATION_CONTAINER=""
location_output="$(zlink_location_start_scoped dotnet-gamequest)" || exit $?
read -r LOCATION_CONTAINER ZLINK_LOCATION_ENDPOINT ZLINK_LOCATION_NAMESPACE <<<"${location_output}"

dotnet build "${SCRIPT_DIR}/GameQuest.csproj" --maxcpucount:1

# Provision shared dependencies before selecting application ports. Keeping the
# bind window short prevents unrelated ephemeral connections from claiming a
# port after the runner has checked it.
if ! command -v docker >/dev/null 2>&1; then
  echo "Docker is required to run the GameQuest sample (it provisions a dedicated Redis container)." >&2
  exit 1
fi
REDIS_CONTAINER="zlink-gamequest-dotnet-redis-${RUN_ID}"
zlink_redis_start_scoped_assign REDIS_CONTAINER GAMEQUEST_REDIS_ENDPOINT "zlink-gamequest-dotnet-redis" redis:7.2-alpine

read -r -a PORTS <<<"$(zlink_sample_pick_ports 10)"

GAMEQUEST_REDIS_KEY_PREFIX="gamequest:dotnet:${RUN_ID}:"
GAMEQUEST_GAMEAPI_A_HTTP_BASE_URL="http://127.0.0.1:${PORTS[0]}"
GAMEQUEST_GAMEAPI_B_HTTP_BASE_URL="http://127.0.0.1:${PORTS[1]}"
GAMEQUEST_API_A_STREAM_BIND_ENDPOINT="tcp://127.0.0.1:${PORTS[2]}"
GAMEQUEST_API_B_STREAM_BIND_ENDPOINT="tcp://127.0.0.1:${PORTS[3]}"
GAMEQUEST_GAMEAPI_A_STREAM_ENDPOINT="${GAMEQUEST_API_A_STREAM_BIND_ENDPOINT}"
GAMEQUEST_GAMEAPI_B_STREAM_ENDPOINT="${GAMEQUEST_API_B_STREAM_BIND_ENDPOINT}"
GAMEQUEST_MISSION_A_HTTP_URL="http://127.0.0.1:${PORTS[4]}"
GAMEQUEST_MISSION_B_HTTP_URL="http://127.0.0.1:${PORTS[5]}"
GAMEQUEST_GAMEAPI_A_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[6]}"
GAMEQUEST_GAMEAPI_B_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[7]}"
GAMEQUEST_MISSION_A_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[8]}"
GAMEQUEST_MISSION_B_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[9]}"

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
  for _ in $(seq 1 "${WAIT_ATTEMPTS}"); do
    if (echo >"/dev/tcp/${host}/${port}") >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for ${name} at ${endpoint}" >&2
  return 1
}

wait_http() {
  local name="$1"
  local endpoint="$2"
  for _ in $(seq 1 "${WAIT_ATTEMPTS}"); do
    if curl -fsS "${endpoint}/health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for ${name} at ${endpoint}" >&2
  return 1
}

start_server() {
  local name="$1"
  local project="$2"
  shift 2
  local project_dir
  local project_name
  local assembly
  project_dir="$(cd "$(dirname "${project}")" && pwd)"
  project_name="$(basename "${project}" .csproj)"
  assembly="${project_dir}/bin/Debug/net8.0/${project_name}.dll"
  dotnet "${assembly}" "$@" >"${LOG_DIR}/${name}.log" 2>&1 &
  PIDS+=("$!")
  SERVER_PIDS["${name}"]="$!"
}

wait_log_contains() {
  local file="$1"
  local pattern="$2"
  for _ in $(seq 1 "${WAIT_ATTEMPTS}"); do
    if grep -Fq -- "${pattern}" "${file}" 2>/dev/null; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for '${pattern}' in ${file}" >&2
  return 1
}

count_log_matches() {
  local file="$1"
  local pattern="$2"
  grep -Fc -- "${pattern}" "${file}" || true
}

require_at_least() {
  local file="$1"
  local pattern="$2"
  wait_log_contains "${file}" "${pattern}"
}

wait_total_at_least() {
  local expected="$1"
  local pattern="$2"
  shift 2
  for _ in $(seq 1 "${WAIT_ATTEMPTS}"); do
    local total=0
    local file
    for file in "$@"; do
      total=$(( total + $(count_log_matches "${file}" "${pattern}") ))
    done
    if (( total >= expected )); then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for ${expected} '${pattern}' row(s)" >&2
  return 1
}

find_owner_mission() {
  local pattern_a="gamequest-owner ready player=player-alice rehydrationCount=2 node=mission-a"
  local pattern_b="gamequest-owner ready player=player-alice rehydrationCount=2 node=mission-b"
  for _ in $(seq 1 "${WAIT_ATTEMPTS}"); do
    if grep -Fq -- "${pattern_a}" "${LOG_DIR}/mission-a.log" 2>/dev/null; then
      echo "mission-a"
      return 0
    fi
    if grep -Fq -- "${pattern_b}" "${LOG_DIR}/mission-b.log" 2>/dev/null; then
      echo "mission-b"
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for the player-alice owner-ready marker" >&2
  return 1
}

find_closing_mission() {
  local pattern_a="gamequest-owner closing-entered player=player-alice rehydrationCount=1 node=mission-a"
  local pattern_b="gamequest-owner closing-entered player=player-alice rehydrationCount=1 node=mission-b"
  for _ in $(seq 1 "${WAIT_ATTEMPTS}"); do
    if grep -Fq -- "${pattern_a}" "${LOG_DIR}/mission-a.log" 2>/dev/null; then
      echo "mission-a"
      return 0
    fi
    if grep -Fq -- "${pattern_b}" "${LOG_DIR}/mission-b.log" 2>/dev/null; then
      echo "mission-b"
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for the player-alice owner-closing-entered marker" >&2
  return 1
}

wait_port redis "tcp://${GAMEQUEST_REDIS_ENDPOINT}"
MISSION_A_CONFIG_FILE="${RUN_DIR}/appsettings.mission-a.json"
MISSION_B_CONFIG_FILE="${RUN_DIR}/appsettings.mission-b.json"
API_A_CONFIG_FILE="${RUN_DIR}/appsettings.api-a.json"
API_B_CONFIG_FILE="${RUN_DIR}/appsettings.api-b.json"
CLIENT_CONFIG_FILE="${RUN_DIR}/appsettings.client.json"
CLOSE_REPLAY_RELEASE_FILE="${RUN_DIR}/close-replay-release"
OWNER_LOSS_RELEASE_FILE="${RUN_DIR}/owner-loss-release"
cat >"$MISSION_A_CONFIG_FILE" <<EOF
{"Sample":{"LogDirectory":"${GAMEQUEST_LOG_DIR}","RedisEndpoint":"${GAMEQUEST_REDIS_ENDPOINT}","RedisKeyPrefix":"${GAMEQUEST_REDIS_KEY_PREFIX}",
    "LocationEndpoint": "${ZLINK_LOCATION_ENDPOINT}",
    "LocationNamespace": "${ZLINK_LOCATION_NAMESPACE}","InstanceName":"mission-a","GameApiAHttpBaseUrl":"${GAMEQUEST_GAMEAPI_A_HTTP_BASE_URL}","MissionAHttpBaseUrl":"${GAMEQUEST_MISSION_A_HTTP_URL}","MissionAMeshEndpoint":"${GAMEQUEST_MISSION_A_MESH_ENDPOINT}"}}
EOF
cat >"$MISSION_B_CONFIG_FILE" <<EOF
{"Sample":{"LogDirectory":"${GAMEQUEST_LOG_DIR}","RedisEndpoint":"${GAMEQUEST_REDIS_ENDPOINT}","RedisKeyPrefix":"${GAMEQUEST_REDIS_KEY_PREFIX}",
    "LocationEndpoint": "${ZLINK_LOCATION_ENDPOINT}",
    "LocationNamespace": "${ZLINK_LOCATION_NAMESPACE}","InstanceName":"mission-b","GameApiAHttpBaseUrl":"${GAMEQUEST_GAMEAPI_A_HTTP_BASE_URL}","MissionBHttpBaseUrl":"${GAMEQUEST_MISSION_B_HTTP_URL}","MissionBMeshEndpoint":"${GAMEQUEST_MISSION_B_MESH_ENDPOINT}"}}
EOF
cat >"$API_A_CONFIG_FILE" <<EOF
{"Sample":{"LogDirectory":"${GAMEQUEST_LOG_DIR}","RedisEndpoint":"${GAMEQUEST_REDIS_ENDPOINT}","RedisKeyPrefix":"${GAMEQUEST_REDIS_KEY_PREFIX}",
    "LocationEndpoint": "${ZLINK_LOCATION_ENDPOINT}",
    "LocationNamespace": "${ZLINK_LOCATION_NAMESPACE}","InstanceName":"api-a","GameApiAHttpBaseUrl":"${GAMEQUEST_GAMEAPI_A_HTTP_BASE_URL}","GameApiAStreamBindEndpoint":"${GAMEQUEST_API_A_STREAM_BIND_ENDPOINT}","GameApiAMeshEndpoint":"${GAMEQUEST_GAMEAPI_A_MESH_ENDPOINT}"}}
EOF
cat >"$API_B_CONFIG_FILE" <<EOF
{"Sample":{"LogDirectory":"${GAMEQUEST_LOG_DIR}","RedisEndpoint":"${GAMEQUEST_REDIS_ENDPOINT}","RedisKeyPrefix":"${GAMEQUEST_REDIS_KEY_PREFIX}",
    "LocationEndpoint": "${ZLINK_LOCATION_ENDPOINT}",
    "LocationNamespace": "${ZLINK_LOCATION_NAMESPACE}","InstanceName":"api-b","GameApiBHttpBaseUrl":"${GAMEQUEST_GAMEAPI_B_HTTP_BASE_URL}","GameApiBStreamBindEndpoint":"${GAMEQUEST_API_B_STREAM_BIND_ENDPOINT}","GameApiBMeshEndpoint":"${GAMEQUEST_GAMEAPI_B_MESH_ENDPOINT}"}}
EOF
cat >"$CLIENT_CONFIG_FILE" <<EOF
{
  "Client": {
    "GameApiAHttpBaseUrl": "${GAMEQUEST_GAMEAPI_A_HTTP_BASE_URL}",
    "GameApiBHttpBaseUrl": "${GAMEQUEST_GAMEAPI_B_HTTP_BASE_URL}",
    "MissionAHttpBaseUrl": "${GAMEQUEST_MISSION_A_HTTP_URL}",
    "MissionBHttpBaseUrl": "${GAMEQUEST_MISSION_B_HTTP_URL}",
    "GameApiAStreamEndpoint": "${GAMEQUEST_GAMEAPI_A_STREAM_ENDPOINT}",
    "GameApiBStreamEndpoint": "${GAMEQUEST_GAMEAPI_B_STREAM_ENDPOINT}",
    "CloseReplayReleaseFile": "${CLOSE_REPLAY_RELEASE_FILE}",
    "OwnerLossReleaseFile": "${OWNER_LOSS_RELEASE_FILE}"
  }
}
EOF

start_server mission-a "${SCRIPT_DIR}/Server/QuestMission/GameQuest.QuestMission.csproj" --config "${MISSION_A_CONFIG_FILE}"
wait_port mission-a-mesh "${GAMEQUEST_MISSION_A_MESH_ENDPOINT}"
wait_http mission-a "${GAMEQUEST_MISSION_A_HTTP_URL}"
wait_log_contains "${LOG_DIR}/mission-a.log" "gamequest-ready kind=instance-factory node=mission-a"

start_server mission-b "${SCRIPT_DIR}/Server/QuestMission/GameQuest.QuestMission.csproj" --config "${MISSION_B_CONFIG_FILE}"
wait_port mission-b-mesh "${GAMEQUEST_MISSION_B_MESH_ENDPOINT}"
wait_http mission-b "${GAMEQUEST_MISSION_B_HTTP_URL}"
wait_log_contains "${LOG_DIR}/mission-b.log" "gamequest-ready kind=instance-factory node=mission-b"

start_server api-a "${SCRIPT_DIR}/Server/GameApi/GameQuest.GameApi.csproj" --config "${API_A_CONFIG_FILE}"
wait_port api-a-stream "${GAMEQUEST_API_A_STREAM_BIND_ENDPOINT}"
wait_port api-a-mesh "${GAMEQUEST_GAMEAPI_A_MESH_ENDPOINT}"
wait_http api-a "${GAMEQUEST_GAMEAPI_A_HTTP_BASE_URL}"
wait_log_contains "${LOG_DIR}/api-a.log" "gamequest-ready kind=stream node=api-a"
wait_log_contains "${LOG_DIR}/api-a.log" "gamequest-ready kind=spot-route node=api-a mesh=gamequest"

start_server api-b "${SCRIPT_DIR}/Server/GameApi/GameQuest.GameApi.csproj" --config "${API_B_CONFIG_FILE}"
wait_port api-b-stream "${GAMEQUEST_API_B_STREAM_BIND_ENDPOINT}"
wait_port api-b-mesh "${GAMEQUEST_GAMEAPI_B_MESH_ENDPOINT}"
wait_http api-b "${GAMEQUEST_GAMEAPI_B_HTTP_BASE_URL}"
wait_log_contains "${LOG_DIR}/api-b.log" "gamequest-ready kind=stream node=api-b"
wait_log_contains "${LOG_DIR}/api-b.log" "gamequest-ready kind=spot-route node=api-b mesh=gamequest"

dotnet run --no-build --project "${SCRIPT_DIR}/Client/GameQuest.Client.csproj" -- \
  --config "${CLIENT_CONFIG_FILE}" >"${LOG_DIR}/client.log" 2>&1 &
CLIENT_PID="$!"
PIDS+=("${CLIENT_PID}")

wait_log_contains "${LOG_DIR}/client.log" "gamequest-client close-replay-armed player=player-alice"
CLOSING_MISSION="$(find_closing_mission)"
touch "${CLOSE_REPLAY_RELEASE_FILE}"
wait_log_contains "${LOG_DIR}/client.log" "gamequest-client owner-loss-armed player=player-alice"
OWNER_MISSION="$(find_owner_mission)"
wait_log_contains "${LOG_DIR}/${OWNER_MISSION}.log" "gamequest-mission replayed player=player-alice rehydrationCount=2"
CLOSING_OBJECT_GENERATION="$(grep -F "gamequest-owner closing-entered player=player-alice rehydrationCount=1 node=${CLOSING_MISSION}" "${LOG_DIR}/${CLOSING_MISSION}.log" | sed -nE 's/.*objectGeneration=([1-9][0-9]*).*/\1/p' | head -n 1)"
REPLAY_OBJECT_GENERATION="$(grep -F "gamequest-mission replayed player=player-alice rehydrationCount=2" "${LOG_DIR}/${OWNER_MISSION}.log" | sed -nE 's/.*objectGeneration=([1-9][0-9]*).*/\1/p' | head -n 1)"
if [[ -z "${CLOSING_OBJECT_GENERATION}" || -z "${REPLAY_OBJECT_GENERATION}" || "${CLOSING_OBJECT_GENERATION}" == "${REPLAY_OBJECT_GENERATION}" ]]; then
  echo "Close replay must execute in a different runtime ObjectGeneration" >&2
  exit 1
fi
OWNER_PID="${SERVER_PIDS["${OWNER_MISSION}"]}"
kill -9 "${OWNER_PID}"
OWNER_STATUS=0
wait "${OWNER_PID}" || OWNER_STATUS=$?
if [[ "${OWNER_STATUS}" != "137" ]]; then
  echo "owner Mission process exited with unexpected status ${OWNER_STATUS}" >&2
  exit 1
fi
remove_owned_pid "${OWNER_PID}"
unset 'SERVER_PIDS[${OWNER_MISSION}]'
touch "${OWNER_LOSS_RELEASE_FILE}"
wait "${CLIENT_PID}"
remove_owned_pid "${CLIENT_PID}"

# Section 10.1: counted across both node logs against a lower bound. An actor send handler runs on
# the node where the actor lives, not where the stream arrived, so per-node counts are unsatisfiable.
wait_total_at_least 4 "gamequest-api event-routed player=" "${LOG_DIR}/api-a.log" "${LOG_DIR}/api-b.log"
wait_total_at_least 4 "gamequest-mission processed player=" "${LOG_DIR}/mission-a.log" "${LOG_DIR}/mission-b.log"

wait_total_at_least 1 "gamequest-mission reconciled player=player-alice quest=" "${LOG_DIR}/mission-a.log" "${LOG_DIR}/mission-b.log"
reconciled_count=$(( $(count_log_matches "${LOG_DIR}/mission-a.log" "gamequest-mission reconciled player=player-alice quest=") + $(count_log_matches "${LOG_DIR}/mission-b.log" "gamequest-mission reconciled player=player-alice quest=") ))
[[ "${reconciled_count}" == "1" ]]
wait_total_at_least 1 "gamequest-mission replayed player=player-alice rehydrationCount=" "${LOG_DIR}/mission-a.log" "${LOG_DIR}/mission-b.log"
replayed_count=$(( $(count_log_matches "${LOG_DIR}/mission-a.log" "gamequest-mission replayed player=player-alice rehydrationCount=") + $(count_log_matches "${LOG_DIR}/mission-b.log" "gamequest-mission replayed player=player-alice rehydrationCount=") ))
[[ "${replayed_count}" == "1" ]]
wait_total_at_least 1 "gamequest-owner unavailable player=player-alice" "${LOG_DIR}/api-a.log" "${LOG_DIR}/api-b.log"
unavailable_count=$(( $(count_log_matches "${LOG_DIR}/api-a.log" "gamequest-owner unavailable player=player-alice") + $(count_log_matches "${LOG_DIR}/api-b.log" "gamequest-owner unavailable player=player-alice") ))
[[ "${unavailable_count}" == "1" ]]
replacement_count=$(( $(count_log_matches "${LOG_DIR}/mission-a.log" "gamequest-owner replacement-handler-invoked player=player-alice") + $(count_log_matches "${LOG_DIR}/mission-b.log" "gamequest-owner replacement-handler-invoked player=player-alice") ))
[[ "${replacement_count}" == "0" ]]
wait_log_contains "${LOG_DIR}/client.log" "gamequest=completed"
wait_log_contains "${LOG_DIR}/client.log" "gamequest-server-evidence=completed"
[[ "$(count_log_matches "${LOG_DIR}/client.log" "gamequest=completed")" == "1" ]]
[[ "$(count_log_matches "${LOG_DIR}/client.log" "gamequest-server-evidence=completed")" == "1" ]]

RUN_SUCCEEDED=1
cleanup >/dev/null 2>&1
trap - EXIT
zlink_sample_assert_graceful_teardown
echo "gamequest-placement=completed"
