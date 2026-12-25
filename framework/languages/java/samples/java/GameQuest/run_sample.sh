#!/usr/bin/env bash
set -euo pipefail
set +m

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$ROOT_DIR/../../runner-common.sh"
zlink_sample_configure_port_pool java

RUN_DIR=""
LOG_DIR=""
location_container_id=""
REDIS_CONTAINER=""
pids=()
declare -A role_pids=()

on_exit() {
  local status="$?"
  trap - EXIT
  if [[ "$status" != "0" && -n "${LOG_DIR}" ]]; then
    for log in "$LOG_DIR"/*.log; do
      [[ -f "$log" ]] || continue
      echo "===== $log =====" >&2
      tail -n 200 "$log" >&2 || true
    done
  fi
  cleanup
  if [[ -n "${RUN_DIR}" ]]; then
    if [[ "${ZLINK_SAMPLE_KEEP_RUN_DIR:-0}" == "1" ]]; then
      echo "runDir=$RUN_DIR"
    else
      rm -rf "$RUN_DIR"
    fi
  fi
  exit "$status"
}
trap on_exit EXIT

RUN_DIR="$(mktemp -d)"
chmod 0700 "${RUN_DIR}"
LOG_DIR="$RUN_DIR/logs"
ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS="mission-a.log mission-b.log api-a.log api-b.log"
BUILD_LOG="$LOG_DIR/build.log"
mkdir -p "$LOG_DIR"

read -r api_a_stream_port api_b_stream_port api_a_http_port api_b_http_port \
  mission_a_channel_port mission_b_channel_port mission_a_http_port mission_b_http_port \
  mission_a_router_port mission_b_router_port <<<"$(zlink_sample_reserve_ports 10)"
api_a_stream="tcp://127.0.0.1:${api_a_stream_port}"
api_b_stream="tcp://127.0.0.1:${api_b_stream_port}"
api_a_http="http://127.0.0.1:${api_a_http_port}"
api_b_http="http://127.0.0.1:${api_b_http_port}"
mission_a_channel="tcp://127.0.0.1:${mission_a_channel_port}"
mission_b_channel="tcp://127.0.0.1:${mission_b_channel_port}"
mission_a_http="http://127.0.0.1:${mission_a_http_port}"
mission_b_http="http://127.0.0.1:${mission_b_http_port}"
mission_a_router="tcp://127.0.0.1:${mission_a_router_port}"
mission_b_router="tcp://127.0.0.1:${mission_b_router_port}"

zlink_sample_start_location "zlink-location-java-sample-gamequest"
zlink_redis_start_scoped_assign REDIS_CONTAINER REDIS_PORT \
  "zlink-redis-java-sample-gamequest" "redis:7.2-alpine"
redis_endpoint="127.0.0.1:${REDIS_PORT}"
redis_key_prefix="gamequest:java:$(date +%s):$$:"

write_role_config() {
  local path="$1"
  local instance="$2"
  local endpoint_key="$3"
  local endpoint="$4"
  local http_endpoint="$5"
  cat >"$path" <<EOF
sample.instanceName=${instance}
sample.logDirectory=${LOG_DIR}
sample.${endpoint_key}=${endpoint}
sample.httpEndpoint=${http_endpoint}
sample.locationEndpoint=${location_endpoint}
sample.locationNamespace=${location_namespace}
sample.redisEndpoint=${redis_endpoint}
sample.redisKeyPrefix=${redis_key_prefix}
EOF
}

mission_a_config="$RUN_DIR/mission-a.properties"
mission_b_config="$RUN_DIR/mission-b.properties"
api_a_config="$RUN_DIR/api-a.properties"
api_b_config="$RUN_DIR/api-b.properties"
client_config="$RUN_DIR/client.properties"
close_replay_release_file="$RUN_DIR/close-replay.release"
owner_unavailable_client_config="$RUN_DIR/owner-unavailable-client.properties"
owner_unavailable_release_file="$RUN_DIR/owner-unavailable.release"
write_role_config "$mission_a_config" mission-a channelEndpoint "$mission_a_channel" "$mission_a_http"
write_role_config "$mission_b_config" mission-b channelEndpoint "$mission_b_channel" "$mission_b_http"
cat >>"$mission_a_config" <<EOF
sample.spotRouterEndpoint=${mission_a_router}
EOF
cat >>"$mission_b_config" <<EOF
sample.spotRouterEndpoint=${mission_b_router}
EOF
write_role_config "$api_a_config" api-a streamEndpoint "$api_a_stream" "$api_a_http"
write_role_config "$api_b_config" api-b streamEndpoint "$api_b_stream" "$api_b_http"
cat >>"$api_a_config" <<EOF
sample.spotRouterEndpoint=${mission_a_channel}
EOF
cat >>"$api_b_config" <<EOF
sample.spotRouterEndpoint=${mission_b_channel}
EOF
write_client_config() {
  local path="$1"
  local scenario="$2"
  cat >"$path" <<EOF
sample.apiAStreamEndpoint=${api_a_stream}
sample.apiBStreamEndpoint=${api_b_stream}
sample.apiAHttpEndpoint=${api_a_http}
sample.apiBHttpEndpoint=${api_b_http}
sample.scenario=${scenario}
EOF
}
write_client_config "$client_config" full
cat >>"$client_config" <<EOF
sample.ownerUnavailableReleaseFile=${close_replay_release_file}
EOF
write_client_config "$owner_unavailable_client_config" owner-unavailable
cat >>"$owner_unavailable_client_config" <<EOF
sample.ownerUnavailableReleaseFile=${owner_unavailable_release_file}
EOF
chmod 0600 "$mission_a_config" "$mission_b_config" "$api_a_config" "$api_b_config" \
  "$client_config" "$owner_unavailable_client_config"

cd "$ROOT_DIR"
if grep -rEn 'markRehydrated|recordRehydrated|owner-rehydrates' Server; then
  echo "fake rehydrate evidence must not remain in GameQuest server code" >&2
  exit 1
fi
grep -q 'addRouteMesh' Server/QuestMission/src/main/java/systems/zlink/samples/gamequest/server/questmission/Program.java
grep -q 'addInstanceSpotFactory' Server/QuestMission/src/main/java/systems/zlink/samples/gamequest/server/questmission/Program.java
grep -rEq 'class PlayerQuestSpot' Server/QuestMission/src/main/java
if grep -rEn 'public synchronized' \
  Server/QuestMission/src/main/java/systems/zlink/samples/gamequest/server/questmission/store/QuestStore.java; then
  echo "player owners must not share one QuestStore monitor" >&2
  exit 1
fi
if grep -rEn '\.enableClient\([^)]' Server; then
  echo "GameQuest channels must use location-store auto discovery" >&2
  exit 1
fi
if grep -rEn '^기준:.*dotnet' sample-porting-inventory.ko.md; then
  echo "GameQuest inventory must use the common sample contract as its authority" >&2
  exit 1
fi
(
  zlink_sample_build_framework_jars_if_available ../../.. \
    --no-daemon --no-parallel --max-workers=1 \
    :zlink-framework-core:jar \
    :zlink-framework-spring-boot-starter:jar \
    :zlink-framework-locations-etcd:jar \
    :zlink-stream-connector:jar --quiet
)
gradle_run :Server:GameApi:installDist :Server:QuestMission:installDist :Client:installDist >"$BUILD_LOG" 2>&1

start_role() {
  local name="$1"
  local binary="$2"
  local config="$3"
  "$binary" --config "$config" >"$LOG_DIR/$name.log" 2>&1 &
  pids+=("$!")
  role_pids["$name"]="$!"
}

wait_log_count() {
  local log="$1"
  local evidence="$2"
  local expected="$3"
  local count
  for _ in $(seq 1 300); do
    count="$(grep -F -c -- "$evidence" "$log" 2>/dev/null || true)"
    if [[ "$count" == "$expected" ]]; then
      return 0
    fi
    if (( count > expected )); then
      echo "Expected $expected '$evidence' in $log, found $count." >&2
      return 1
    fi
    sleep 0.1
  done
  echo "Timed out waiting for $expected '$evidence' in $log." >&2
  return 1
}

wait_log_at_least() {
  local log="$1"
  local evidence="$2"
  local minimum="$3"
  local count
  for _ in $(seq 1 300); do
    count="$(grep -F -c -- "$evidence" "$log" 2>/dev/null || true)"
    if (( count >= minimum )); then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for at least $minimum '$evidence' in $log." >&2
  return 1
}

log_count() {
  local evidence="$1"
  shift
  local total=0
  local log
  local count
  for log in "$@"; do
    count="$(grep -F -c -- "$evidence" "$log" 2>/dev/null || true)"
    total=$((total + count))
  done
  printf '%s\n' "$total"
}

wait_log_total_at_least() {
  local evidence="$1"
  local minimum="$2"
  shift 2
  local total
  for _ in $(seq 1 300); do
    total="$(log_count "$evidence" "$@")"
    if (( total >= minimum )); then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for at least $minimum '$evidence' across logs." >&2
  return 1
}

wait_log_total_count() {
  local evidence="$1"
  local expected="$2"
  shift 2
  local total
  for _ in $(seq 1 300); do
    total="$(log_count "$evidence" "$@")"
    if (( total == expected )); then
      return 0
    fi
    if (( total > expected )); then
      echo "Expected $expected '$evidence' across logs, found $total." >&2
      return 1
    fi
    sleep 0.1
  done
  echo "Timed out waiting for $expected '$evidence' across logs." >&2
  return 1
}

remove_crashed_role_from_cleanup() {
  local name="$1"
  local crashed_pid="${role_pids[$name]}"
  local -a remaining=()
  local pid
  for pid in "${pids[@]}"; do
    [[ "$pid" == "$crashed_pid" ]] || remaining+=("$pid")
  done
  pids=("${remaining[@]}")
  ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS="${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS//$name.log/}"
}

start_role mission-a "$(app_bin Server/QuestMission QuestMission)" "$mission_a_config"
start_role mission-b "$(app_bin Server/QuestMission QuestMission)" "$mission_b_config"
wait_port "$mission_a_router"
wait_port "$mission_b_router"
wait_http "$mission_a_http"
wait_http "$mission_b_http"

start_role api-a "$(app_bin Server/GameApi GameApi)" "$api_a_config"
start_role api-b "$(app_bin Server/GameApi GameApi)" "$api_b_config"
wait_port "$api_a_stream"
wait_port "$api_b_stream"
wait_port "$mission_a_channel"
wait_port "$mission_b_channel"
wait_http "$api_a_http"
wait_http "$api_b_http"
wait_log_count "$LOG_DIR/mission-a.log" \
  "gamequest-ready kind=instance-factory node=mission-a" 1
wait_log_count "$LOG_DIR/mission-b.log" \
  "gamequest-ready kind=instance-factory node=mission-b" 1
wait_log_count "$LOG_DIR/api-a.log" "gamequest-ready kind=stream node=api-a" 1
wait_log_count "$LOG_DIR/api-b.log" "gamequest-ready kind=stream node=api-b" 1
wait_log_count "$LOG_DIR/api-a.log" \
  "gamequest-ready kind=spot-route node=api-a mesh=gamequest.player-quests" 1
wait_log_count "$LOG_DIR/api-b.log" \
  "gamequest-ready kind=spot-route node=api-b mesh=gamequest.player-quests" 1

"$(app_bin Client Client)" --config "$client_config" >"$LOG_DIR/client.log" 2>&1 &
client_pid="$!"
pids+=("$client_pid")
wait_log_count "$LOG_DIR/client.log" "gamequest-close-requested player=player-alice" 1
curl --fail --silent --request POST \
  "$mission_a_http/self-check/owner/player-alice/close" \
  | grep -q '"closed":true'
wait_log_total_count "gamequest-mission closing player=player-alice generation=" 1 \
  "$LOG_DIR/mission-a.log" "$LOG_DIR/mission-b.log"
touch "$close_replay_release_file"
wait "$client_pid"
cat "$LOG_DIR/client.log"

grep -q "gamequest-server-evidence=completed" "$LOG_DIR/client.log"
grep -q "gamequest=completed" "$LOG_DIR/client.log"
wait_log_total_at_least "gamequest-api event-routed player=" 4 \
  "$LOG_DIR/api-a.log" "$LOG_DIR/api-b.log"
wait_log_total_at_least "gamequest-mission processed player=" 4 \
  "$LOG_DIR/mission-a.log" "$LOG_DIR/mission-b.log"
wait_log_total_count \
  "gamequest-mission reconciled player=player-alice quest=first-hunt" 1 \
  "$LOG_DIR/mission-a.log" "$LOG_DIR/mission-b.log"

grep -q "gamequest-close-replay=completed" "$LOG_DIR/client.log"
alice_events="$(curl --fail --silent "$mission_a_http/self-check/events")"
grep -q '"questId":"first-hunt"' <<<"$alice_events"
grep -q '"eventType":"QuestProgressReconciledEvent"' <<<"$alice_events"
grep -q '"currentCount":5' <<<"$alice_events"
wait_log_total_count \
  "gamequest-mission replayed player=player-alice generation=" 1 \
  "$LOG_DIR/mission-a.log" "$LOG_DIR/mission-b.log"
closing_generation="$(sed -n 's/.*gamequest-mission closing player=player-alice generation=\([0-9]*\).*/\1/p' "$LOG_DIR/mission-a.log" "$LOG_DIR/mission-b.log")"
replay_generation="$(sed -n 's/.*gamequest-mission replayed player=player-alice generation=\([0-9]*\).*/\1/p' "$LOG_DIR/mission-a.log" "$LOG_DIR/mission-b.log")"
if [[ -z "$closing_generation" || -z "$replay_generation" || "$closing_generation" == "$replay_generation" ]]; then
  echo "Close replay must execute in a new runtime ObjectGeneration." >&2
  exit 1
fi

"$(app_bin Client Client)" --config "$owner_unavailable_client_config" \
  >"$LOG_DIR/owner-unavailable-client.log" 2>&1 &
owner_unavailable_client_pid="$!"
pids+=("$owner_unavailable_client_pid")
wait_log_count "$LOG_DIR/owner-unavailable-client.log" "gamequest-owner-join-completed" 1
wait_log_total_count "gamequest-owner-initialized player=player-owner-unavailable" 1 \
  "$LOG_DIR/mission-a.log" "$LOG_DIR/mission-b.log"
owner_node=""
if grep -F -q "gamequest-owner-initialized player=player-owner-unavailable node=mission-a" \
  "$LOG_DIR/mission-a.log"; then
  owner_node="mission-a"
else
  owner_node="mission-b"
fi
kill -9 "${role_pids[$owner_node]}"
wait "${role_pids[$owner_node]}" || true
remove_crashed_role_from_cleanup "$owner_node"
touch "$owner_unavailable_release_file"
wait "$owner_unavailable_client_pid"
wait_log_count "$LOG_DIR/api-a.log" \
  "gamequest-owner unavailable player=player-owner-unavailable" 1
if [[ "$(log_count "gamequest-owner replacement-handler-invoked player=player-owner-unavailable" \
  "$LOG_DIR/mission-a.log" "$LOG_DIR/mission-b.log")" != "0" ]]; then
  echo "Replacement handler ran after the owner process was killed." >&2
  exit 1
fi

echo "gamequest-placement=completed"
