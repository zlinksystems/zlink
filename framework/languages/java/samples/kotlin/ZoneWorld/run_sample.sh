#!/usr/bin/env bash
set -euo pipefail
set +m
umask 077

SCRIPT_PATH="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
ROOT_DIR="$(dirname "$SCRIPT_PATH")"
source "$ROOT_DIR/../../runner-common.sh"
zlink_sample_configure_port_pool kotlin
cd "$ROOT_DIR"

SCENARIO=all
TEST_SE_OWNER=0
TEST_HOLD_D1_SOURCE_LEAVE=0
G4_CHILD=0; G4_PROVEN=0; B8_CHILD=0; B8_PROVEN=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --g4-child) G4_CHILD=1 ;;
    --b8-child) B8_CHILD=1 ;;
    --test-se-owner) TEST_SE_OWNER=1 ;;
    --test-hold-d1-source-leave) TEST_HOLD_D1_SOURCE_LEAVE=1 ;;
    full|all) SCENARIO=all ;;
    *) SCENARIO="$1" ;;
  esac
  shift
done
if [[ "$TEST_SE_OWNER" == 1 && "$SCENARIO" != ZW-D1 ]]; then
  echo "Forced SE ownership requires a targeted ZW-D1 run." >&2
  exit 2
fi
if [[ "$TEST_HOLD_D1_SOURCE_LEAVE" == 1 && "$TEST_SE_OWNER" != 1 ]]; then
  echo "ZW-D1 source leave injection requires forced SE ownership." >&2
  exit 2
fi

selected() { [[ "$SCENARIO" == all || ",${SCENARIO}," == *",$1,"* ]]; }

if [[ "$G4_CHILD" == 0 ]] && selected ZW-G4; then
  if ZLINK_SAMPLE_KEEP_RUN_DIR="${ZLINK_SAMPLE_KEEP_RUN_DIR:-0}" bash "$SCRIPT_PATH" --g4-child ZW-G4; then
    G4_PROVEN=1
  else
    echo "scenario ZW-G4 blocked: isolated crash lane failed" >&2
  fi
  if [[ "$SCENARIO" == ZW-G4 ]]; then [[ "$G4_PROVEN" == 1 ]] && exit 0 || exit 1; fi
fi
if [[ "$B8_CHILD" == 0 ]] && selected ZW-B8; then
  if ZLINK_SAMPLE_KEEP_RUN_DIR="${ZLINK_SAMPLE_KEEP_RUN_DIR:-0}" bash "$SCRIPT_PATH" --b8-child ZW-B8; then
    B8_PROVEN=1
  else
    echo "scenario ZW-B8 blocked: isolated command-44 lane failed" >&2
  fi
  if [[ "$SCENARIO" == ZW-B8 ]]; then [[ "$B8_PROVEN" == 1 ]] && exit 0 || exit 1; fi
fi

RUN_DIR="$(mktemp -d)"; chmod 0700 "$RUN_DIR"
LOG_DIR="$RUN_DIR/logs"; CONFIG_DIR="$RUN_DIR/config"; mkdir -p "$LOG_DIR" "$CONFIG_DIR"
d1_source_leave_file=""
if [[ "$TEST_HOLD_D1_SOURCE_LEAVE" == 1 ]]; then
  d1_source_leave_file="$RUN_DIR/d1-source-leave"
fi
zlink_sample_init_framework_roles
pids=(); redis_container_id=""; declare -A node_pid

cleanup_sample() {
  local status=$?; trap - EXIT; set +e
  set_cleanup_status() { return "$1"; }
  set_cleanup_status "$status"
  cleanup
  if [[ "${ZLINK_SAMPLE_KEEP_RUN_DIR:-0}" == 1 ]]; then echo "runDir=$RUN_DIR"; else rm -rf "$RUN_DIR"; fi
  exit "$status"
}
trap cleanup_sample EXIT

read -r mesh1 mesh2 replacement_mesh1 replacement_mesh2 ops_stream ops_mesh gateway_stream gateway_mesh \
  spare_mesh preview_port <<<"$(zlink_sample_reserve_ports 10)"
zlink_redis_start_scoped_assign redis_container_id redis_port \
  "zlink-redis-kotlin-sample-zoneworld" "${ZLINK_REDIS_IMAGE:-redis:7.2-alpine}"
redis_endpoint="127.0.0.1:${redis_port}"
redis_key_prefix="zoneworld:kotlin:$(basename "$RUN_DIR"):$$:"

write_server_config() {
  local path=$1 role=$2 node=$3 mesh=$4 stream=$5 subscriber=${6:-false} disable_bots=${7:-false} allow_empty=${8:-false} fault=${9:-}
  local bind_host=127.0.0.1 advertise=""
  if [[ "$B8_CHILD" == 1 && "$role" != ops && "$subscriber" != true ]]; then bind_host=127.0.0.2; advertise=127.0.0.1; fi
  {
    echo "sample.zone-capacity=$(case "$node" in zone-node-1) echo 1;; zone-node-2) echo 3;; *) echo 0;; esac)"
    echo "sample.role=$role"; echo "sample.node-id=$node"
    echo "sample.mesh-endpoint=tcp://${bind_host}:${mesh}"
    echo "sample.stream-endpoint=tcp://127.0.0.1:${stream}"
    echo "sample.redis-endpoint=$redis_endpoint"; echo "sample.redis-key-prefix=$redis_key_prefix"
    echo "sample.subscriber-only=$subscriber"; echo "sample.disable-bots=$disable_bots"
    echo "sample.allow-empty-zone-set=$allow_empty"; echo "sample.fault-tick-zone=$fault"
    echo "sample.mesh-advertise-host=$advertise"
    if [[ "$TEST_SE_OWNER" == 1 && "$node" == zone-node-1 ]]; then
      echo "sample.test-zone-claim=zone-se"
    fi
    if [[ -n "$d1_source_leave_file" && "$node" == zone-node-2 ]]; then
      echo "sample.test-d1-source-leave-file=$d1_source_leave_file"
    fi
  } >"$path"; chmod 0600 "$path"
}
write_server_config "$CONFIG_DIR/zone-node-1.properties" zone zone-node-1 "$mesh1" 0 false false false '*'
write_server_config "$CONFIG_DIR/zone-node-2.properties" zone zone-node-2 "$mesh2" 0
write_server_config "$CONFIG_DIR/zone-node-3.properties" zone zone-node-3 "$spare_mesh" 0 true true true
# One replacement configuration per node, and it is the only configuration a restart uses.
# A stopped owner's zones stay with the incarnation that owned them, so a restarted node
# reaches ready with no zones and spawns no bots, whether it was stopped or killed.
write_server_config "$CONFIG_DIR/zone-node-1-replacement.properties" zone zone-node-1 "$replacement_mesh1" 0 false true true
write_server_config "$CONFIG_DIR/zone-node-2-replacement.properties" zone zone-node-2 "$replacement_mesh2" 0 false true true
write_server_config "$CONFIG_DIR/ops.properties" ops ops "$ops_mesh" "$ops_stream"
write_server_config "$CONFIG_DIR/gateway.properties" gateway gateway "$gateway_mesh" "$gateway_stream"

if grep -rEn 'ZoneWorldSpec\.(zonesOf|nodeOf)|setRoutingId\(|\bzn[12]\b' Server Shared --include='*.kt'; then
  echo "fixed placement/routing id found in Kotlin ZoneWorld" >&2; exit 1
fi

echo "==> build"
zlink_sample_build_framework_jars_if_available ../../.. \
  --no-daemon --no-parallel --max-workers=1 \
  :zlink-framework-core:jar :zlink-framework-spring-boot-starter:jar \
  :zlink-framework-locations-redis:jar :zlink-framework-kotlin:jar :zlink-stream-connector:jar --quiet
gradle_run :Server:installDist :Client:installDist >/dev/null
SERVER_BIN="$(app_bin Server Server)"; CLIENT_BIN="$(app_bin Client Client)"

start() {
  local name=$1; shift
  if [[ "$1" == "$SERVER_BIN" ]]; then
    zlink_sample_register_framework_role "$LOG_DIR" "$name.log"
  fi
  "$@" >>"$LOG_DIR/$name.log" 2>&1 &
  pids+=("$!"); node_pid[$name]=$!; echo "    started $name pid=$!"
}
forget_pid() { local target=$1 kept=() pid; for pid in "${pids[@]:-}"; do [[ "$pid" == "$target" ]] || kept+=("$pid"); done; pids=("${kept[@]:-}"); }
kill_node() {
  local name=$1 sig=${2:-KILL} pid
  pid=${node_pid[$name]:-}; [[ -n "$pid" ]] || return 0
  kill -"$sig" "$pid" 2>/dev/null || true
  if [[ "$sig" == TERM ]]; then
    zlink_sample_wait_node_shutdown "$name" "$pid" "$LOG_DIR"
  fi
  wait "$pid" 2>/dev/null || true
  forget_pid "$pid"; unset "node_pid[$name]"
  if [[ "$sig" != KILL ]]; then
    ( ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS="$name.log"
      zlink_sample_verify_framework_termination "$LOG_DIR" ) || exit 1
  fi
  zlink_sample_unregister_framework_role "$name.log"
}
next_line() { [[ -f "$1" ]] && echo $(( $(wc -l <"$1") + 1 )) || echo 1; }
wait_log() {
  local name=$1 pattern=$2 first=${3:-1} limit=${4:-600}
  for ((i=0;i<limit;i++)); do grep -q "$pattern" <(tail -n +"$first" "$LOG_DIR/$name.log" 2>/dev/null) && return 0; sleep .1; done
  echo "Timed out waiting for '$pattern' in $name after line $first" >&2; tail -80 "$LOG_DIR/$name.log" >&2 || true; return 1
}
wait_log_while_running() {
  local name=$1 pattern=$2 first=$3 pid=$4 limit=${5:-600}
  for ((i=0;i<limit;i++)); do
    grep -q "$pattern" <(tail -n +"$first" "$LOG_DIR/$name.log" 2>/dev/null) && return 0
    kill -0 "$pid" 2>/dev/null || return 1
    sleep .1
  done
  return 1
}
wait_b8_evidence_while_running() {
  local pattern=$1 pid=$2 limit=${3:-600}
  shift 3
  for ((i=0;i<limit;i++)); do
    grep -Fq "$pattern" "$@" 2>/dev/null && return 0
    kill -0 "$pid" 2>/dev/null || return 1
    sleep .1
  done
  return 1
}
# A ZoneNode never prints its own RID. The RID reaches an observer only through the Ops
# node status report (sample README 9.2-7, 9.3), so read it from ops.log and wait there for
# the incarnation that started at line $first of that log to report.
routing_id() {
  local node=$1 first=${2:-1} limit=${3:-900}
  wait_log ops "node status observed\. node=$node, rid=zn-" "$first" "$limit" || return 1
  tail -n +"$first" "$LOG_DIR/ops.log" \
    | sed -nE "s/.*node status observed\. node=$node, rid=(zn-[0-9a-f-]+).*/\1/p" | tail -1
}
is_zone_rid() { [[ "$1" =~ ^zn-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$ ]]; }

client_config() {
  local id=$1 path
  path="$CONFIG_DIR/client-${id//,/-}.properties"
  {
    echo "sample.gateway-endpoint=tcp://127.0.0.1:${gateway_stream}"
    echo "sample.ops-endpoint=tcp://127.0.0.1:${ops_stream}"
    echo "sample.scenarios=$id"; echo "sample.stream-trace=$( [[ "${ZLINK_JAVA_STREAM_TRACE:-}" == "1" ]] && echo true || echo false )"
    echo "sample.fault-arm-file=$RUN_DIR/b8-block-command-44"
    if [[ "$id" == ZW-D1 && -n "$d1_source_leave_file" ]]; then
      echo "sample.test-d1-source-leave-file=$d1_source_leave_file"
    fi
  } >"$path"; chmod 0600 "$path"; echo "$path"
}
run_client() { local id=$1 config; config="$(client_config "$id")"; "$CLIENT_BIN" --config "$config" 2>&1 | tee -a "$LOG_DIR/client.log"; return "${PIPESTATUS[0]}"; }

start_zone() {
  local name=$1 config_name first
  # Every restart is a replacement: same NodeId, a new RID on the node's own replacement
  # endpoint, ready with no zones. The stop kind does not change that, so the configuration
  # follows from the node name alone.
  config_name="$name-replacement"
  first="$(next_line "$LOG_DIR/$name.log")"
  start "$name" "$SERVER_BIN" --config "$CONFIG_DIR/$config_name.properties"
  wait_log_while_running "$name" 'topology=ready' "$first" "${node_pid[$name]}" 900 || return 1
  wait_log_while_running "$name" 'node status report submitted' "$first" "${node_pid[$name]}" 900
}

if [[ "$B8_CHILD" == 1 ]]; then
  for spec in "zone-node-1:$mesh1" "zone-node-2:$mesh2" "gateway:$gateway_mesh"; do
    name=${spec%%:*}; port=${spec##*:}
    start "proxy-$name" java "$ZLINK_SAMPLES_ROOT/Support/SessionRouteBlockProxy.java" \
      --listen-host 127.0.0.1 --listen-port "$port" --target-host 127.0.0.2 --target-port "$port" \
      --arm-file "$RUN_DIR/b8-block-command-44"
    wait_log "proxy-$name" proxy-ready
  done
fi

echo "==> topology"
start ops "$SERVER_BIN" --config "$CONFIG_DIR/ops.properties"; wait_log ops 'ZLINK_FRAMEWORK_READY' 1 900
if selected ZW-G2 && [[ "$G4_CHILD" == 0 ]]; then
  start zone-node-2 "$SERVER_BIN" --config "$CONFIG_DIR/zone-node-2.properties"
  wait_log zone-node-2 topology=ready 1 900
  start zone-node-1 "$SERVER_BIN" --config "$CONFIG_DIR/zone-node-1.properties"
else
  start zone-node-1 "$SERVER_BIN" --config "$CONFIG_DIR/zone-node-1.properties"
  ready_pattern=topology=ready
  if [[ "$TEST_SE_OWNER" == 1 ]]; then
    ready_pattern='topology=ready node=zone-node-1 zones=zone-se'
  fi
  wait_log zone-node-1 "$ready_pattern" 1 900
  start zone-node-2 "$SERVER_BIN" --config "$CONFIG_DIR/zone-node-2.properties"
fi
wait_log zone-node-1 topology=ready 1 900; wait_log zone-node-2 topology=ready 1 900
wait_log zone-node-1 'node status report submitted' 1 900
wait_log zone-node-2 'node status report submitted' 1 900
rid1="$(routing_id zone-node-1)"; rid2="$(routing_id zone-node-2)"
start gateway "$SERVER_BIN" --config "$CONFIG_DIR/gateway.properties"; wait_log gateway ZLINK_FRAMEWORK_READY 1 900
start zone-node-3 "$SERVER_BIN" --config "$CONFIG_DIR/zone-node-3.properties"; wait_log zone-node-3 topology=ready 1 900

run_client LAYOUT

RUNNER_LOG="$LOG_DIR/runner.log"; : >"$RUNNER_LOG"; status=0
# From here every scenario owns an explicit verdict. A blocked ID must not stop
# the remaining canonical ledger from running.
set +e
pass() { echo "scenario $1 passed" | tee -a "$RUNNER_LOG"; }
fail() { echo "scenario $1 failed" | tee -a "$RUNNER_LOG" >&2; echo "    $2" >&2; status=1; }
[[ "$G4_PROVEN" == 1 ]] && pass ZW-G4
[[ "$B8_PROVEN" == 1 ]] && pass ZW-B8

if [[ "$B8_CHILD" == 1 ]]; then
  first="$(next_line "$LOG_DIR/client.log")"; run_client ZW-B8 & client_pid=$!
  wait_log_while_running client 'scenario ZW-B8 armed actor=' "$first" "$client_pid" 900 \
    || { wait "$client_pid" || true; exit 1; }
  armed_line="$(tail -n +"$first" "$LOG_DIR/client.log" | grep -F 'scenario ZW-B8 armed actor=' | tail -1)"
  actor="${armed_line#*actor=}"; actor="${actor%% target=*}"; target="${armed_line##* target=}"
  : >"$RUN_DIR/b8-block-command-44"
  if ! wait_b8_evidence_while_running blocked-command-44 "$client_pid" 600 "$LOG_DIR"/proxy-*.log; then
    wait "$client_pid" || true
    echo "scenario ZW-B8 failed: precondition unmet: fault proxy did not intercept command 44" >&2
    exit 1
  fi
  commit_pattern="zone actor joined zone=$target actor=$actor "
  if ! wait_b8_evidence_while_running "$commit_pattern" "$client_pid" 600 "$LOG_DIR"/zone-node-[12].log; then
    wait "$client_pid" || true
    echo "scenario ZW-B8 failed: precondition unmet: target relocation commit was not observed for actor $actor in $target" >&2
    exit 1
  fi
  rm -f "$RUN_DIR/b8-block-command-44"
  if ! wait "$client_pid"; then
    echo "scenario ZW-B8 failed: post-boundary reconnect did not rebind the existing relocated Actor" >&2
    exit 1
  fi
  pass ZW-B8; exit 0
fi

if [[ "$G4_CHILD" == 1 ]]; then
  old="$rid2"; first="$(next_line "$LOG_DIR/client.log")"; target_first="$(next_line "$LOG_DIR/zone-node-2.log")"
  run_client ZW-G4 & client_pid=$!
  wait_log_while_running client 'scenario ZW-G4 armed node=zone-node-2' "$first" "$client_pid" 900 \
    || { wait "$client_pid" || true; exit 1; }
  wait_log zone-node-2 'crash-boundary join pending' "$target_first" 900 \
    || { wait "$client_pid" || true; echo "scenario ZW-G4 failed: crash boundary not reached on zone-node-2" >&2; exit 1; }
  kill_node zone-node-2 KILL
  wait "$client_pid" || { echo "scenario ZW-G4 failed" >&2; exit 1; }
  tail -n +"$first" "$LOG_DIR/client.log" | grep -Fxq 'scenario ZW-G4 passed' || { echo "scenario ZW-G4 failed" >&2; exit 1; }
  ops_first="$(next_line "$LOG_DIR/ops.log")"; start_zone zone-node-2
  new="$(routing_id zone-node-2 "$ops_first")"
  first="$(next_line "$LOG_DIR/client.log")"
  if is_zone_rid "$new" && [[ "$new" != "$old" ]] && run_client ZW-G4-fresh \
      && tail -n +"$first" "$LOG_DIR/client.log" | grep -Fq "scenario ZW-G4-fresh owner=$new "; then
    pass ZW-G4; exit 0
  fi
  echo "scenario ZW-G4 failed: replacement RID/fresh object placement failed" >&2; exit 1
fi

selected ZW-G1 && { if is_zone_rid "$rid1" && is_zone_rid "$rid2" && [[ "$rid1" != "$rid2" ]]; then pass ZW-G1; else fail ZW-G1 "noncanonical or duplicate RID"; fi; }
selected ZW-G2 && { if is_zone_rid "$rid2"; then pass ZW-G2-rid; else fail ZW-G2 "reverse-start RID invalid"; fi; }
selected ZW-G5 && pass ZW-G5

client_ids=(ZW-A1 ZW-A2 ZW-A3 ZW-A4 ZW-A5 ZW-B1 ZW-B2 ZW-B3 ZW-B5 ZW-B6 ZW-B7 ZW-C1 ZW-C4 ZW-D1 ZW-E1 ZW-E2 ZW-E3 ZW-E4 ZW-E6 ZW-F1 ZW-F3 ZW-F4)
for id in "${client_ids[@]}"; do
  selected "$id" || continue
  if ! run_client "$id"; then fail "$id" "client-visible scenario failed; inspect client/role logs"; fi
done
selected ZW-G2 && { run_client ZW-G2 || fail ZW-G2 "reverse-start operations failed"; }

run_with_stop() {
  local id=$1 mode=$2 first line node pid
  selected "$id" || return 0
  first="$(next_line "$LOG_DIR/client.log")"; run_client "$id" & pid=$!
  if ! wait_log_while_running client "scenario $id armed node=" "$first" "$pid" 900; then wait "$pid" || true; fail "$id" "client did not arm"; return; fi
  line="$(tail -n +"$first" "$LOG_DIR/client.log" | grep "scenario $id armed node=" | tail -1)"; node=${line##*node=}
  kill_node "$node" "$mode"; wait "$pid" || fail "$id" "client verdict failed after stop"
  # The restart is part of the scenario's verdict. Without this the runner reported every
  # scenario as passed and only the teardown wait noticed the node that never came back.
  if ! start_zone "$node"; then fail "$id" "replacement did not reach topology ready"; fi
}
run_with_stop ZW-B4 KILL
run_with_stop ZW-C2 TERM
run_with_stop ZW-C3 KILL

if selected ZW-E5; then
  run_client ZW-E5-arm || fail ZW-E5-arm "could not store maintenance"
  first="$(next_line "$LOG_DIR/client.log")"; run_client ZW-E5 & client_pid=$!
  if ! wait_log_while_running client 'scenario ZW-E5 restore armed' "$first" "$client_pid" 900; then
    wait "$client_pid" || true; fail ZW-E5 "client did not arm restart observation"
  else
    kill_node zone-node-2 KILL
    if ! wait_log_while_running client 'scenario ZW-E5 replacement waiting' "$first" "$client_pid" 900; then
      wait "$client_pid" || true; fail ZW-E5 "client did not observe the stopped node"
    elif start_zone zone-node-2; then
      wait "$client_pid" || fail ZW-E5 "maintenance not restored"
    else
      fail ZW-E5 "replacement did not reach topology ready"
    fi
  fi
fi

checks_all() { local id=$1 pattern=$2; shift 2; selected "$id" || return 0; local log; for log in "$@"; do grep -q "$pattern" "$LOG_DIR/$log" || { fail "$id" "missing '$pattern' in $log"; return; }; done; pass "$id"; }
checks_all ZW-D1-subscribers 'fanout subscriber received announcement' zone-node-1.log zone-node-2.log
checks_all ZW-D1-spots 'zone spot: announcement delivered' zone-node-1.log zone-node-2.log
selected ZW-D2 && { grep -q 'fanout subscriber received announcement' "$LOG_DIR/zone-node-3.log" && pass ZW-D2 || fail ZW-D2 "third subscriber missed publish"; }

if selected ZW-F1; then
  bots="$(grep -ho 'bot spawned. bot=[a-z0-9-]*' "$LOG_DIR"/zone-node-[12].log | sort -u | wc -l)"
  [[ "$bots" == 8 ]] && pass ZW-F1-population || fail ZW-F1-population "bot roster count=$bots"
fi
if selected ZW-F2; then
  boundary="$(grep -F 'ops-bot-boundary ' "$LOG_DIR/client.log" | head -1)"
  bot="${boundary#*bot=}"; bot="${bot%% source=*}"
  target="${boundary##* target=}"
  crossed=""
  for ((i=0;i<300;i++)); do
    if grep -F "player=$bot, bot=true, initial=false" "$LOG_DIR/$target.log" >/dev/null; then crossed="$bot"; break; fi
    sleep .1
  done
  [[ -n "$crossed" ]] && pass ZW-F2 || fail ZW-F2 "no correlated cross-owner bot handoff"
fi
selected ZW-F4 && { if grep -q "No current session binding exists for actor 'bot-" "$LOG_DIR"/zone-node-*.log; then fail ZW-F4-no-push "push attempted to bot"; else pass ZW-F4-no-push; fi; }

if selected ZW-B5; then
  line="$(grep 'message-follow-one-way completed' "$LOG_DIR/client.log" | tail -1 || true)"; actor="$(sed -nE 's/.*actor=([^ ]+).*/\1/p' <<<"$line")"
  hits="$( { grep -F "message-follow probe one-way handled. actor=$actor," "$LOG_DIR"/zone-node-*.log 2>/dev/null || true; } | wc -l)"
  [[ -n "$actor" && "$hits" == 1 ]] && pass ZW-B5 || fail ZW-B5 "one-way exact-once handler hits=$hits"
fi
if selected ZW-B6; then
  line="$(grep 'message-follow-request completed' "$LOG_DIR/client.log" | tail -1 || true)"
  actor="$(sed -nE 's/.*actor=([^ ]+).*/\1/p' <<<"$line")"
  request="$(sed -nE 's/.*request=([^ ]+).*/\1/p' <<<"$line")"
  hits="$( { grep -F "message-follow probe handled. actor=$actor, probe=$request," "$LOG_DIR"/zone-node-*.log 2>/dev/null || true; } | wc -l)"
  [[ -n "$actor" && -n "$request" && "$hits" == 1 ]] && pass ZW-B6 || fail ZW-B6 "request exact-once handler hits=$hits"
fi

if selected ZW-G3; then
  old="$rid2"; kill_node zone-node-2 TERM
  ops_first="$(next_line "$LOG_DIR/ops.log")"
  start zone-node-replacement "$SERVER_BIN" --config "$CONFIG_DIR/zone-node-2-replacement.properties"
  if wait_log_while_running zone-node-replacement topology=ready 1 "${node_pid[zone-node-replacement]}" 900; then
    new="$(routing_id zone-node-2 "$ops_first")"
    first="$(next_line "$LOG_DIR/client.log")"
    if is_zone_rid "$new" && [[ "$new" != "$old" ]] && run_client ZW-G3-fresh \
        && tail -n +"$first" "$LOG_DIR/client.log" | grep -Fq "scenario ZW-G3-fresh owner=$new "; then
      pass ZW-G3
    else
      fail ZW-G3 "replacement RID/fresh object placement failed"
    fi
  else
    fail ZW-G3 "replacement did not reach topology ready"
  fi
fi

declare -A passed=(); while read -r id; do passed[$id]=1; done < <(sed -nE 's/^scenario ([A-Za-z0-9-]+) passed$/\1/p' "$LOG_DIR/client.log" "$RUNNER_LOG" 2>/dev/null)
phase() { local marker=$1; shift; local id; for id in "$@"; do [[ -n "${passed[$id]:-}" ]] || { echo "!! $marker withheld: $id did not pass" >&2; status=1; return; }; done; echo "$marker"; }
if [[ "$SCENARIO" == all ]]; then
  phase zoneworld-relocation=completed ZW-B2 ZW-B3 ZW-B5 ZW-B6 ZW-B7 ZW-B8 ZW-F2
  phase zoneworld-border-sync=completed ZW-B1 ZW-B4
  phase zoneworld-ops-observe=completed ZW-C1 ZW-C2 ZW-C3 ZW-C4
  phase zoneworld-ops-announce=completed ZW-D1 ZW-D1-subscribers ZW-D1-spots ZW-D2
  phase zoneworld-ops-maintenance=completed ZW-E1 ZW-E2 ZW-E3 ZW-E4 ZW-E5 ZW-E6
  phase zoneworld=completed \
    ZW-A1 ZW-A2 ZW-A3 ZW-A4 ZW-A5 \
    ZW-B1 ZW-B2 ZW-B3 ZW-B4 ZW-B5 ZW-B6 ZW-B7 ZW-B8 \
    ZW-C1 ZW-C2 ZW-C3 ZW-C4 ZW-D1 ZW-D1-subscribers ZW-D1-spots ZW-D2 \
    ZW-E1 ZW-E2 ZW-E3 ZW-E4 ZW-E5 ZW-E5-arm ZW-E6 \
    ZW-F1 ZW-F1-population ZW-F2 ZW-F3 ZW-F4 ZW-F4-no-push \
    ZW-G1 ZW-G2-rid ZW-G2 ZW-G3 ZW-G4 ZW-G5
fi
echo "==> logs: $LOG_DIR"
exit "$status"
