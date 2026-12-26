#!/usr/bin/env bash
set -euo pipefail
umask 077

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../redis-common.sh"
source "${SCRIPT_DIR}/../location-common.sh"
RUN_DIR="$(mktemp -d)"
RUN_ID="$(basename "${RUN_DIR}")-$$-${RANDOM}"
LOG_DIR="${RUN_DIR}/logs"
BINGO_LOG_DIR="${RUN_DIR}/sample-logs"
mkdir -p "${LOG_DIR}" "${BINGO_LOG_DIR}"

PIDS=()
REDIS_CONTAINER=""
RUN_SUCCEEDED=0
BINGO_REDIS_KEY_PREFIX="bingo:dotnet:${RUN_ID}:"

cleanup() {
  local cleanup_status=0
  set +e
  find "${RUN_DIR}" -type f -name "*.json" -delete 2>/dev/null || true
  zlink_sample_stop_processes "${PIDS[@]}"
  zlink_location_remove_by_id "${LOCATION_CONTAINER:-}" || cleanup_status=$?
  if [[ -n "${REDIS_CONTAINER}" ]]; then
    zlink_redis_remove_by_id "${REDIS_CONTAINER}" || cleanup_status=$?
  fi
  zlink_sample_copy_evidence "${RUN_DIR}" "Bingo"
  if [[ "${RUN_SUCCEEDED}" == "1" ]]; then
    rm -rf "${RUN_DIR}"
  else
    echo "runDir=${RUN_DIR}"
  fi
  return "${cleanup_status}"

}
trap zlink_sample_exit_trap EXIT
LOCATION_CONTAINER=""
location_output="$(zlink_location_start_scoped dotnet-bingo)" || exit $?
read -r LOCATION_CONTAINER ZLINK_LOCATION_ENDPOINT ZLINK_LOCATION_NAMESPACE <<<"${location_output}"

read -r -a PORTS <<<"$(zlink_sample_pick_ports 11)"

BINGO_API_A_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[0]}"
BINGO_API_B_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[1]}"
BINGO_PLAY_A_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[2]}"
BINGO_PLAY_B_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[3]}"
BINGO_SESSION_A_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[4]}"
BINGO_SESSION_B_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[5]}"
BINGO_SESSION_A_STREAM_ENDPOINT="tcp://127.0.0.1:${PORTS[6]}"
BINGO_SESSION_B_STREAM_ENDPOINT="tcp://127.0.0.1:${PORTS[7]}"
BINGO_API_A_MATCHMAKING_ENDPOINT="tcp://127.0.0.1:${PORTS[8]}"
BINGO_API_B_MATCHMAKING_ENDPOINT="tcp://127.0.0.1:${PORTS[9]}"
BINGO_MATCHMAKING_MESH_ENDPOINT="tcp://127.0.0.1:${PORTS[10]}"
API_A_CONFIG_FILE="${RUN_DIR}/appsettings.api-a.json"
API_B_CONFIG_FILE="${RUN_DIR}/appsettings.api-b.json"
PLAY_A_CONFIG_FILE="${RUN_DIR}/appsettings.play-a.json"
PLAY_B_CONFIG_FILE="${RUN_DIR}/appsettings.play-b.json"
SESSION_A_CONFIG_FILE="${RUN_DIR}/appsettings.session-a.json"
SESSION_B_CONFIG_FILE="${RUN_DIR}/appsettings.session-b.json"
CLIENT_CONFIG_FILE="${RUN_DIR}/appsettings.client.json"
MATCHMAKING_CONFIG_FILE="${RUN_DIR}/appsettings.matchmaking.json"

endpoint_host() {
  local endpoint="$1"
  endpoint="${endpoint#tcp://}"
  echo "${endpoint%:*}"
}

endpoint_port() {
  local endpoint="$1"
  endpoint="${endpoint#tcp://}"
  echo "${endpoint##*:}"
}

wait_port() {
  local name="$1"
  local endpoint="$2"
  local host
  local port
  host="$(endpoint_host "${endpoint}")"
  port="$(endpoint_port "${endpoint}")"
  for _ in $(seq 1 600); do
    if (echo >"/dev/tcp/${host}/${port}") >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for ${name} at ${endpoint}" >&2
  return 1
}

wait_log_count() {
  local expected="$1"
  local pattern="$2"
  shift 2
  local actual=0
  for _ in $(seq 1 300); do
    actual="$({ grep -Eh "${pattern}" "$@" 2>/dev/null || true; } | wc -l)"
    if [[ "${actual}" == "${expected}" ]]; then
      return 0
    fi
    if (( actual > expected )); then
      break
    fi
    sleep 0.1
  done
  echo "Expected ${expected} matches for '${pattern}' in $*, found ${actual}." >&2
  return 1
}

if ! command -v docker >/dev/null 2>&1; then
  echo "Docker is required to run the Bingo sample." >&2
  exit 1
fi
REDIS_CONTAINER="zlink-bingo-dotnet-redis-${RUN_ID}"
zlink_redis_start_scoped_assign REDIS_CONTAINER BINGO_REDIS_ENDPOINT "zlink-bingo-dotnet-redis" redis:7.2-alpine
wait_port redis "tcp://${BINGO_REDIS_ENDPOINT}"

write_server_config() {
  local path="$1" node_name="$2" mesh_endpoint="$3" matchmaking_endpoint="${4:-}" stream_endpoint="${5:-}"
  cat >"$path" <<EOF
{
  "Sample": {
    "LogDirectory": "${BINGO_LOG_DIR}",
    "RedisEndpoint": "${BINGO_REDIS_ENDPOINT}",
    "RedisKeyPrefix": "${BINGO_REDIS_KEY_PREFIX}",
    "LocationEndpoint": "${ZLINK_LOCATION_ENDPOINT}",
    "LocationNamespace": "${ZLINK_LOCATION_NAMESPACE}",
    "NodeName": "$node_name",
    "MeshEndpoint": "$mesh_endpoint"$(if [[ -n "$matchmaking_endpoint" ]]; then printf ',\n    "MatchmakingMeshEndpoint": "%s"' "$matchmaking_endpoint"; fi)$(if [[ -n "$stream_endpoint" ]]; then printf ',\n    "StreamEndpoint": "%s"' "$stream_endpoint"; fi)
  }
}
EOF
}

write_server_config "$API_A_CONFIG_FILE" a "$BINGO_API_A_MESH_ENDPOINT" "$BINGO_API_A_MATCHMAKING_ENDPOINT"
write_server_config "$API_B_CONFIG_FILE" b "$BINGO_API_B_MESH_ENDPOINT" "$BINGO_API_B_MATCHMAKING_ENDPOINT"
write_server_config "$PLAY_A_CONFIG_FILE" a "$BINGO_PLAY_A_MESH_ENDPOINT"
write_server_config "$PLAY_B_CONFIG_FILE" b "$BINGO_PLAY_B_MESH_ENDPOINT"
write_server_config "$SESSION_A_CONFIG_FILE" a "$BINGO_SESSION_A_MESH_ENDPOINT" "" "$BINGO_SESSION_A_STREAM_ENDPOINT"
write_server_config "$SESSION_B_CONFIG_FILE" b "$BINGO_SESSION_B_MESH_ENDPOINT" "" "$BINGO_SESSION_B_STREAM_ENDPOINT"
write_server_config "$MATCHMAKING_CONFIG_FILE" matchmaking "$BINGO_MATCHMAKING_MESH_ENDPOINT"
cat >"$CLIENT_CONFIG_FILE" <<EOF
{
  "Client": {
    "LogDirectory": "${BINGO_LOG_DIR}",
    "SessionAStreamEndpoint": "${BINGO_SESSION_A_STREAM_ENDPOINT}",
    "SessionBStreamEndpoint": "${BINGO_SESSION_B_STREAM_ENDPOINT}"
  }
}
EOF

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
}

dotnet build "${SCRIPT_DIR}/Bingo.csproj" --maxcpucount:1

# Start B before A. The sample must not depend on the process named "a" becoming
# Ready first; Framework placement selects from the Ready owners it discovers.
start_server play-b "${SCRIPT_DIR}/Server/Play/Bingo.Server.Play.csproj" --config "${PLAY_B_CONFIG_FILE}"
wait_port play-b-mesh "${BINGO_PLAY_B_MESH_ENDPOINT}"
start_server play-a "${SCRIPT_DIR}/Server/Play/Bingo.Server.Play.csproj" --config "${PLAY_A_CONFIG_FILE}"
wait_port play-a-mesh "${BINGO_PLAY_A_MESH_ENDPOINT}"

start_server matchmaking "${SCRIPT_DIR}/Server/Matchmaking/Bingo.Server.Matchmaking.csproj" --config "${MATCHMAKING_CONFIG_FILE}"
wait_port matchmaking-mesh "${BINGO_MATCHMAKING_MESH_ENDPOINT}"

start_server api-a "${SCRIPT_DIR}/Server/Api/Bingo.Server.Api.csproj" --config "${API_A_CONFIG_FILE}"
wait_port api-a-mesh "${BINGO_API_A_MESH_ENDPOINT}"
wait_port api-a-matchmaking "${BINGO_API_A_MATCHMAKING_ENDPOINT}"
start_server api-b "${SCRIPT_DIR}/Server/Api/Bingo.Server.Api.csproj" --config "${API_B_CONFIG_FILE}"
wait_port api-b-mesh "${BINGO_API_B_MESH_ENDPOINT}"
wait_port api-b-matchmaking "${BINGO_API_B_MATCHMAKING_ENDPOINT}"

start_server session-a "${SCRIPT_DIR}/Server/Session/Bingo.Server.Session.csproj" --config "${SESSION_A_CONFIG_FILE}"
wait_port session-a-mesh "${BINGO_SESSION_A_MESH_ENDPOINT}"
wait_port session-a-stream "${BINGO_SESSION_A_STREAM_ENDPOINT}"
start_server session-b "${SCRIPT_DIR}/Server/Session/Bingo.Server.Session.csproj" --config "${SESSION_B_CONFIG_FILE}"
wait_port session-b-mesh "${BINGO_SESSION_B_MESH_ENDPOINT}"
wait_port session-b-stream "${BINGO_SESSION_B_STREAM_ENDPOINT}"

wait_log_count 1 "bingo-ready kind=peer-route node=play-a peer=play-b" "${LOG_DIR}/play-a.log"
wait_log_count 1 "bingo-ready kind=peer-route node=play-b peer=play-a" "${LOG_DIR}/play-b.log"
wait_log_count 1 "bingo-ready kind=mesh-route node=api-a mesh=matchmaking" "${LOG_DIR}/api-a.log"
wait_log_count 1 "bingo-ready kind=mesh-route node=api-a mesh=room" "${LOG_DIR}/api-a.log"
wait_log_count 1 "bingo-ready kind=mesh-route node=api-b mesh=matchmaking" "${LOG_DIR}/api-b.log"
wait_log_count 1 "bingo-ready kind=mesh-route node=api-b mesh=room" "${LOG_DIR}/api-b.log"
wait_log_count 1 "bingo-ready kind=mesh-route node=session-a mesh=room" "${LOG_DIR}/session-a.log"
wait_log_count 1 "bingo-ready kind=mesh-route node=session-b mesh=room" "${LOG_DIR}/session-b.log"

dotnet run --no-build --project "${SCRIPT_DIR}/Client/Bingo.Client.csproj" -- \
  --config "${CLIENT_CONFIG_FILE}" >"${LOG_DIR}/client.log" 2>&1

grep -q "bingo=completed" "${LOG_DIR}/client.log"
grep -Eq "stream-message sample=Bingo .*kind=response.*name=AuthenticateRes" "${LOG_DIR}/client.log"
grep -Eq "stream-message sample=Bingo .*kind=push.*name=BingoGameStartedNotify" "${LOG_DIR}/client.log"
PLAY_LOGS=("${LOG_DIR}/play-a.log" "${LOG_DIR}/play-b.log")
SESSION_LOGS=("${LOG_DIR}/session-a.log" "${LOG_DIR}/session-b.log")
wait_log_count 1 "bingo-record fetched actor=player-1 wins=0 losses=0" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-record fetched actor=player-2 wins=0 losses=0" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-record reported actor=player-1 wins=1 losses=0" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-record reported actor=player-2 wins=0 losses=1" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle room-leave actor=player-1" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle room-leave actor=player-2" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle room-leave actor=observer" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle entry-leave actor=player-1" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle entry-leave actor=player-2" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle entry-leave actor=observer" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle entry-destroy-complete actor=player-1" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle entry-destroy-complete actor=player-2" "${PLAY_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle session-disconnect actor=player-1 destroy=false" "${SESSION_LOGS[@]}"
wait_log_count 1 "bingo-lifecycle session-disconnect actor=player-2 destroy=false" "${SESSION_LOGS[@]}"
wait_log_count 2 "bingo-lifecycle room-close spot=" "${PLAY_LOGS[@]}"
wait_log_count 0 "bingo-record reported actor=observer" "${PLAY_LOGS[@]}"
wait_log_count 0 "bingo-lifecycle entry-destroy-complete actor=observer" "${PLAY_LOGS[@]}"
grep -Eq "zlink metric name=zlink\.stream\.connections\.(active|opened)" "${LOG_DIR}/session-a.log"
grep -Eq "zlink metric name=zlink\.spot\.(count|queue\.depth)" "${LOG_DIR}/play-a.log"
# Reaching this marker proves the six placement checks in the common sample
# contract through one owner-neutral run: no fixed NodeRid exists in the generated
# configuration, B started before A, Actor and room creation completed through the
# managers, global ActorId/SpotId routing remained usable, and the level-bucket
# Instance Spot returned the same reservation to both players.
echo "bingo-placement=completed"
RUN_SUCCEEDED=1
