#!/usr/bin/env bash

# Synced by scripts/verify-framework-runner-isolation.py for standalone samples.
readonly ZLINK_CONTAINER_SETUP_SECONDS=60
# Keep cleanup and readiness independent of provisioning.
readonly ZLINK_RUNNER_REDIS_DOCKER_TIMEOUT_SECONDS=10

# The samples run what Gradle built, so they must run it on the JDK Gradle
# compiled with. gradle/zlink-jvm-runtime.sh owns that decision (#517).
ZLINK_SAMPLES_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${ZLINK_SAMPLES_ROOT}/gradle/zlink-jvm-runtime.sh"
zlink_jvm_require_toolchain_runtime || return 1
source "${ZLINK_SAMPLES_ROOT}/location-common.sh"

# The Location server takes its host port from the LOCATION range, and so does the Redis of a
# sample that keeps its own data there.
zlink_sample_configure_port_pool() {
  local language="$1"
  case "${language}" in
    java)
      ZLINK_SAMPLE_LOCATION_PORT_MIN=24000
      ZLINK_SAMPLE_LOCATION_PORT_MAX=24099
      ZLINK_SAMPLE_APP_PORT_MIN=24100
      ZLINK_SAMPLE_APP_PORT_MAX=25999
      ;;
    kotlin)
      ZLINK_SAMPLE_LOCATION_PORT_MIN=26000
      ZLINK_SAMPLE_LOCATION_PORT_MAX=26099
      ZLINK_SAMPLE_APP_PORT_MIN=26100
      ZLINK_SAMPLE_APP_PORT_MAX=27999
      ;;
    *)
      printf 'Unsupported JVM sample language for port allocation: %s\n' "${language}" >&2
      return 1
      ;;
  esac
}

zlink_sample_require_port_pool() {
  if [[ -z "${ZLINK_SAMPLE_LOCATION_PORT_MIN:-}" \
      || -z "${ZLINK_SAMPLE_LOCATION_PORT_MAX:-}" \
      || -z "${ZLINK_SAMPLE_APP_PORT_MIN:-}" \
      || -z "${ZLINK_SAMPLE_APP_PORT_MAX:-}" ]]; then
    echo 'JVM sample port pool is not configured.' >&2
    return 1
  fi
}

zlink_sample_reserve_ports_in_range() {
  local count="$1"
  local minimum="$2"
  local maximum="$3"
  java "${ZLINK_SAMPLES_ROOT}/Support/ReservePorts.java" "${count}" "${minimum}" "${maximum}"
}

zlink_sample_reserve_ports() {
  local count="$1"
  zlink_sample_require_port_pool || return 1
  zlink_sample_reserve_ports_in_range \
    "${count}" "${ZLINK_SAMPLE_APP_PORT_MIN}" "${ZLINK_SAMPLE_APP_PORT_MAX}"
}

zlink_sample_reserve_endpoints() {
  local count="$1"
  local ports=()
  local port

  read -r -a ports <<<"$(zlink_sample_reserve_ports "${count}")"
  for port in "${ports[@]}"; do
    printf '127.0.0.1:%s ' "${port}"
  done
  printf '\n'
}

zlink_sample_descendants() {
  local pid="$1"
  local child
  (pgrep -P "${pid}" 2>/dev/null || true) | while read -r child; do
    zlink_sample_descendants "${child}"
    echo "${child}"
  done
}

descendants() {
  zlink_sample_descendants "$@"
}

zlink_sample_print_logs() {
  local status="$1"
  if declare -F print_logs >/dev/null 2>&1; then
    print_logs "${status}"
  fi
}

zlink_sample_preserve_logs() {
  local log_dir="$1"
  local root="${ZLINK_SAMPLE_FAILURE_LOG_ROOT:-}"
  [[ -n "${root}" && -d "${log_dir}" ]] || return 0
  local prefix="${ZLINK_SAMPLE_FAILURE_LOG_PREFIX:-sample}"
  local preserved_dir="${root}/${prefix}-$(date +%Y%m%d-%H%M%S)-$$"
  mkdir -p "${preserved_dir}"
  cp -a "${log_dir}/." "${preserved_dir}/"
  echo "Sample failure logs: ${preserved_dir}" >&2
}

# macOS ships bash 3.2, so this file uses no associative array, nameref, EPOCHREALTIME
# or BASHPID, and never expands a possibly empty array under `set -u`.
#
# ROLE_LOGS lists the registered log names; ROLE_LOG_OFFSETS lists `<log name>=<first line of
# the current process>`. Both are space separated.
zlink_sample_init_framework_roles() {
  ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS=""
  ZLINK_SAMPLE_FRAMEWORK_ROLE_LOG_OFFSETS=""
}

# A role that was listed without being registered starts at line 1.
zlink_sample_framework_role_first_line() {
  local role_log="$1"
  local entry
  for entry in ${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOG_OFFSETS:-}; do
    if [[ "${entry%=*}" == "${role_log}" ]]; then
      printf '%s\n' "${entry##*=}"
      return 0
    fi
  done
  printf '1\n'
}

zlink_sample_register_framework_role() {
  local log_dir="$1"
  local role_log="$2"
  local first_line=1
  if [[ -f "${log_dir}/${role_log}" ]]; then
    first_line=$(( $(wc -l <"${log_dir}/${role_log}") + 1 ))
  fi
  zlink_sample_unregister_framework_role "${role_log}"
  ZLINK_SAMPLE_FRAMEWORK_ROLE_LOG_OFFSETS="${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOG_OFFSETS:+${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOG_OFFSETS} }${role_log}=${first_line}"
  ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS="${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS:+${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS} }${role_log}"
}

zlink_sample_unregister_framework_role() {
  local role_log="$1"
  local entry
  local retained_logs=""
  local retained_offsets=""
  for entry in ${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS:-}; do
    [[ "${entry}" == "${role_log}" ]] \
      || retained_logs="${retained_logs:+${retained_logs} }${entry}"
  done
  for entry in ${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOG_OFFSETS:-}; do
    [[ "${entry%=*}" == "${role_log}" ]] \
      || retained_offsets="${retained_offsets:+${retained_offsets} }${entry}"
  done
  ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS="${retained_logs}"
  ZLINK_SAMPLE_FRAMEWORK_ROLE_LOG_OFFSETS="${retained_offsets}"
}

zlink_sample_print_framework_failure_evidence() {
  local log_dir="$1"
  shift
  local role_log
  local node_name
  local log_file
  local first_line
  local -a role_logs=("$@")
  local -a evidence_role_logs=()
  # File names between newlines, a newline at both ends.
  local seen_logs=$'\n'
  for role_log in "${role_logs[@]}"; do
    [[ -n "${role_log}" ]] || continue
    if [[ "${seen_logs}" != *$'\n'"${role_log}"$'\n'* ]]; then
      evidence_role_logs+=("${role_log}")
      seen_logs="${seen_logs}${role_log}"$'\n'
    fi
  done
  while IFS= read -r -d '' log_file; do
    role_log="${log_file##*/}"
    case "${role_log}" in
      *.err.log|client.log|runner.log)
        continue
        ;;
    esac
    if [[ "${seen_logs}" != *$'\n'"${role_log}"$'\n'* ]]; then
      evidence_role_logs+=("${role_log}")
      seen_logs="${seen_logs}${role_log}"$'\n'
    fi
  done < <(find "${log_dir}" -maxdepth 1 -type f -name '*.log' -print0 | sort -z)
  for role_log in "${evidence_role_logs[@]}"; do
    node_name="${role_log%.log}"
    log_file="${log_dir}/${role_log}"
    first_line="$(zlink_sample_framework_role_first_line "${role_log}")"
    printf '=== Framework lifecycle failure evidence node=%s ===\n' "${node_name}"
    if [[ -f "${log_file}" ]]; then
      tail -n 200 "${log_file}" | awk -v prefix="[${node_name}] " '{ print prefix $0 }'
      printf '%s\n' "--- termination markers node=${node_name} ---"
      {
        tail -n +"${first_line}" "${log_file}" \
          | grep -E 'ZLINK_FRAMEWORK_(READY|TERMINATION)' || true
      } | awk -v prefix="[${node_name}] " '{ print prefix $0 }'
    else
      printf '[%s] <missing log: %s>\n' "${node_name}" "${log_file}"
      printf '%s\n' "--- termination markers node=${node_name} ---"
      printf '[%s] <no termination markers>\n' "${node_name}"
    fi
    printf '%s\n' "=== End framework lifecycle failure evidence node=${node_name} ==="
  done
}

zlink_sample_verify_framework_termination() {
  local log_dir="$1"
  [[ -n "${log_dir}" ]] || return 0
  local role_log
  local ready_count
  local termination_count
  local stopped_count
  local force_stopped_count
  local failed=0
  local -a role_logs=()
  read -r -a role_logs <<< "${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS:-}"
  if (( ${#role_logs[@]} == 0 )); then
    echo "Framework role logs are not configured for this sample: ${log_dir}" >&2
    return 1
  fi
  for role_log in "${role_logs[@]}"; do
    local log_file="${log_dir}/${role_log}"
    local first_line
    first_line="$(zlink_sample_framework_role_first_line "${role_log}")"
    if [[ ! -f "${log_file}" ]]; then
      echo "Framework role log is missing: ${log_file}" >&2
      failed=1
      continue
    fi
    ready_count="$(tail -n +"${first_line}" "${log_file}" | grep -c 'ZLINK_FRAMEWORK_READY' || true)"
    termination_count="$(tail -n +"${first_line}" "${log_file}" | grep -c 'ZLINK_FRAMEWORK_TERMINATION outcome=' || true)"
    stopped_count="$(tail -n +"${first_line}" "${log_file}" | grep -c 'ZLINK_FRAMEWORK_TERMINATION outcome=STOPPED reason=NONE' || true)"
    force_stopped_count="$(tail -n +"${first_line}" "${log_file}" | grep -c 'ZLINK_FRAMEWORK_TERMINATION outcome=FORCE_STOPPED' || true)"
    if [[ "${ready_count}" != "1" || "${termination_count}" != "1" \
        || "${stopped_count}" != "1" || "${force_stopped_count}" != "0" ]]; then
      echo "Framework lifecycle evidence is incomplete: ${log_file}" >&2
      echo "READY=${ready_count} TERMINATION=${termination_count} \
STOPPED_NONE=${stopped_count} FORCE_STOPPED=${force_stopped_count}" >&2
      grep -E 'ZLINK_FRAMEWORK_(READY|TERMINATION)' "${log_file}" || true
      failed=1
    fi
  done
  if [[ "${failed}" != "0" ]]; then
    zlink_sample_print_framework_failure_evidence "${log_dir}" "${role_logs[@]}"
    return 1
  fi
  return 0
}

zlink_sample_capture_node_thread_dump() {
  local name="$1" pid="$2" log_dir="$3"
  if kill -0 "${pid}" >/dev/null 2>&1; then
    jcmd "${pid}" Thread.print >"${log_dir}/${name}-shutdown-${pid}.threads.txt" 2>&1 || true
  fi
}

zlink_sample_wait_node_shutdown() {
  local name="$1" pid="$2" log_dir="$3" attempt
  local shutdown_started=${SECONDS} dump_captured=0
  for attempt in $(seq 1 "${ZLINK_SAMPLE_CLEANUP_WAIT_ATTEMPTS:-900}"); do
    kill -0 "${pid}" >/dev/null 2>&1 || return 0
    if (( !dump_captured && SECONDS - shutdown_started >= 20 )); then
      zlink_sample_capture_node_thread_dump "${name}" "${pid}" "${log_dir}"
      dump_captured=1
    fi
    sleep 0.1
  done
  kill -9 "${pid}" >/dev/null 2>&1 || true
}

cleanup() {
  local status="$?"
  local cleanup_status=0
  local force_killed=0
  local zlink_sample_log_dir="${log_dir:-${LOG_DIR:-}}"
  local shutdown_started dump_captured=0
  set +e
  zlink_sample_print_logs "${status}"
  local -a zlink_sample_pids=()
  if declare -p pids >/dev/null 2>&1; then
    zlink_sample_pids=(${pids[@]+"${pids[@]}"})
  elif declare -p PIDS >/dev/null 2>&1; then
    zlink_sample_pids=(${PIDS[@]+"${PIDS[@]}"})
  fi
  if (( ${#zlink_sample_pids[@]} > 0 )); then
    for ((i=${#zlink_sample_pids[@]}-1; i>=0; i--)); do
      local pid="${zlink_sample_pids[$i]}"
      for child in $(zlink_sample_descendants "${pid}"); do
        kill "${child}" >/dev/null 2>&1 || true
      done
      kill "${pid}" >/dev/null 2>&1 || true
    done
    shutdown_started=${SECONDS}
    local any_alive=1
    # Runtime drain uses the public 30-second deadline and may then finish its
    # bounded owner/resource cleanup. The default 90-second observation window
    # must complete before the runner uses SIGKILL.
    for attempt in $(seq 1 "${ZLINK_SAMPLE_CLEANUP_WAIT_ATTEMPTS:-900}"); do
      any_alive=0
      for pid in "${zlink_sample_pids[@]}"; do
        if kill -0 "${pid}" >/dev/null 2>&1; then
          any_alive=1
          break
        fi
        for child in $(zlink_sample_descendants "${pid}"); do
          if kill -0 "${child}" >/dev/null 2>&1; then
            any_alive=1
            break
          fi
        done
      done
      if [[ "${any_alive}" == "0" ]]; then
        break
      fi
      if (( !dump_captured && SECONDS - shutdown_started >= 20 )) \
          && declare -p node_pid >/dev/null 2>&1; then
        for name in "${!node_pid[@]}"; do
          zlink_sample_capture_node_thread_dump "${name}" "${node_pid[$name]}" \
            "${zlink_sample_log_dir}"
        done
        dump_captured=1
      fi
      sleep 0.1
    done
    if [[ "${any_alive}" == "1" ]]; then
      force_killed=1
      for ((i=${#zlink_sample_pids[@]}-1; i>=0; i--)); do
        local pid="${zlink_sample_pids[$i]}"
        for child in $(zlink_sample_descendants "${pid}"); do
          kill -9 "${child}" >/dev/null 2>&1 || true
        done
        kill -9 "${pid}" >/dev/null 2>&1 || true
      done
    fi
    set +m
    for pid in "${zlink_sample_pids[@]}"; do
      wait "${pid}" >/dev/null 2>&1
      local wait_status="$?"
      case "${wait_status}" in
        0|143)
          ;;
        *)
          echo "Sample process ${pid} exited during cleanup with status ${wait_status}." >&2
          if [[ "${cleanup_status}" == "0" ]]; then
            cleanup_status="${wait_status}"
          fi
          ;;
      esac
    done
    if [[ "${force_killed}" == "1" && "${cleanup_status}" == "0" ]]; then
      echo "Sample cleanup exceeded the graceful shutdown deadline." >&2
      cleanup_status=1
    fi
  fi
  if [[ "${status}" == "0" && "${cleanup_status}" == "0" ]]; then
    if ! zlink_sample_verify_framework_termination "${zlink_sample_log_dir}"; then
      cleanup_status=1
    fi
  fi
  if [[ "${status}" != "0" || "${cleanup_status}" != "0" ]]; then
    zlink_sample_preserve_logs "${zlink_sample_log_dir}"
  fi
  if [[ -n "${location_container_id:-}" ]]; then
    zlink_location_remove_by_id "${location_container_id}" || true
  fi
  if [[ -n "${redis_container_id:-}" ]]; then
    zlink_redis_remove_by_id "${redis_container_id}" || true
  elif [[ -n "${REDIS_CONTAINER:-}" ]]; then
    zlink_redis_remove_by_id "${REDIS_CONTAINER}" || true
  fi
  if [[ "${status}" != "0" ]]; then
    return "${status}"
  fi
  if [[ "${cleanup_status}" != "0" ]]; then
    exit "${cleanup_status}"
  fi
  return "${cleanup_status}"
}

wait_port() {
  local host="$1"
  local port="${2:-}"
  if [[ "${port}" == tcp://* ]]; then
    local endpoint="${port#tcp://}"
    host="${endpoint%:*}"
    port="${endpoint##*:}"
  elif [[ "${port}" == http://* ]]; then
    local endpoint="${port#http://}"
    host="${endpoint%:*}"
    port="${endpoint##*:}"
  elif [[ "${port}" == redis://* ]]; then
    local endpoint="${port#redis://}"
    host="${endpoint%:*}"
    port="${endpoint##*:}"
  elif [[ "${host}" == tcp://* ]]; then
    local endpoint="${host#tcp://}"
    host="${endpoint%:*}"
    port="${endpoint##*:}"
  elif [[ "${host}" == http://* ]]; then
    local endpoint="${host#http://}"
    host="${endpoint%:*}"
    port="${endpoint##*:}"
  elif [[ "${host}" == redis://* ]]; then
    local endpoint="${host#redis://}"
    host="${endpoint%:*}"
    port="${endpoint##*:}"
  elif [[ "${host}" == *:* && -z "${port}" ]]; then
    port="${host##*:}"
    host="${host%:*}"
  fi
  local deadline=$((SECONDS + ${ZLINK_SAMPLE_WAIT_SECONDS:-60}))
  while (( SECONDS < deadline )); do
    if (echo >"/dev/tcp/${host}/${port}") >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for ${host}:${port}" >&2
  return 1
}

wait_http() {
  local url="$1"
  local deadline=$((SECONDS + ${ZLINK_SAMPLE_WAIT_SECONDS:-60}))
  while (( SECONDS < deadline )); do
    if curl -fsS "${url}/health" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for ${url}/health" >&2
  return 1
}

wait_http_health() {
  wait_http "$@"
}

wait_framework_ready_logs() {
  local log_dir="$1"
  local require_peer_ready="${2:-0}"
  local deadline=$((SECONDS + ${ZLINK_SAMPLE_WAIT_SECONDS:-60}))
  local -a role_logs=()
  read -r -a role_logs <<< "${ZLINK_SAMPLE_FRAMEWORK_ROLE_LOGS:-}"
  if (( ${#role_logs[@]} == 0 )); then
    echo "Framework role logs are not configured for this sample: ${log_dir}" >&2
    return 1
  fi
  while (( SECONDS < deadline )); do
    local all_ready=1
    local log_file role_log
    for role_log in "${role_logs[@]}"; do
      log_file="${log_dir}/${role_log}"
      if [[ ! -f "${log_file}" ]]; then
        all_ready=0
        break
      fi
      if ! grep -q 'ZLINK_FRAMEWORK_READY' "${log_file}"; then
        all_ready=0
        break
      fi
    done
    local peer_ready=1
    if [[ "${require_peer_ready}" == "1" ]]; then
      for role_log in "${role_logs[@]}"; do
        log_file="${log_dir}/${role_log}"
        if [[ ! -f "${log_file}" ]]; then
          peer_ready=0
          break
        fi
        if ! grep -q 'ZLINK_FRAMEWORK_PEER_READY' "${log_file}"; then
          peer_ready=0
          break
        fi
      done
    fi
    if [[ "${all_ready}" == "1" \
        && "${peer_ready}" == "1" ]]; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for Framework readiness in ${log_dir}" >&2
  return 1
}

wait_framework_peer_ready_counts() {
  local log_dir="$1"
  shift
  local deadline=$((SECONDS + ${ZLINK_SAMPLE_WAIT_SECONDS:-60}))
  while (( SECONDS < deadline )); do
    local all_ready=1
    local spec log_name expected actual
    for spec in "$@"; do
      log_name="${spec%%:*}"
      expected="${spec##*:}"
      if [[ -z "${log_name}" || -z "${expected}" || ! "${expected}" =~ ^[0-9]+$ ]]; then
        echo "Invalid Framework peer readiness specification: ${spec}" >&2
        return 1
      fi
      if [[ ! -f "${log_dir}/${log_name}" ]]; then
        all_ready=0
        break
      fi
      actual="$({
        grep -E 'ZLINK_FRAMEWORK_PEER_READY' "${log_dir}/${log_name}" || true
      } | { grep -oE 'peer=[^ ]+' || true; } | sort -u | wc -l | tr -d ' ')"
      if (( actual < expected )); then
        all_ready=0
        break
      fi
    done
    if [[ "${all_ready}" == "1" ]]; then
      return 0
    fi
    sleep 0.1
  done
  echo "Timed out waiting for Framework peer topology in ${log_dir}" >&2
  return 1
}

# One checkout shares Gradle output, so its Java and Kotlin sample builds share
# one lock. Different checkouts do not share output and use different locks.
zlink_sample_gradle_lock_path() {
  # Same key as the runner templates and redis-common.ps1: the first 16 hex
  # digits of SHA-256 over the checkout root of this file.
  local here
  here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  printf '/tmp/zlink-framework-java-kotlin-sample-gradle-%s.lock' \
    "$(git -C "${here}" rev-parse --show-toplevel | tr -d '\r\n' | sha256sum | cut -c1-16)"
}

zlink_sample_gradle_locked() {
  local lock_path
  lock_path="$(zlink_sample_gradle_lock_path)"
  if ! command -v flock >/dev/null 2>&1; then
    echo 'flock is required to serialize Java and Kotlin sample builds.' >&2
    return 1
  fi
  (
    exec 9>"${lock_path}"
    if ! flock --exclusive --nonblock 9; then
      printf '[%s] gradle lock wait: %s\n' "$(date '+%Y-%m-%dT%H:%M:%S%z')" "${lock_path}" >&2
      flock --exclusive 9
    fi
    printf '[%s] gradle lock acquired: %s\n' "$(date '+%Y-%m-%dT%H:%M:%S%z')" "${lock_path}" >&2
    # The build must not inherit the lock descriptor; a Gradle daemon would keep it.
    "$@" 9>&-
  )
}

# Rebuilds the framework jars a monorepo dev-loop wants fresh, only when this
# checkout actually has the framework source above the sample (`framework_root`
# is `../../..` from a sample directory). The examples mirror has no such root --
# `zlink.samples.packageMode` already resolves these same jars from Maven
# Central for the sample's own build (verified: the sample's own installDist
# succeeds without this step when the framework root is absent), so skipping
# it there is not a loss, just a no-op.
zlink_sample_build_framework_jars_if_available() {
  local framework_root="$1"
  shift
  if [[ ! -f "${framework_root}/settings.gradle.kts" ]]; then
    return 0
  fi
  (
    cd "${framework_root}"
    zlink_sample_gradle_locked ./gradlew "$@"
  )
}

gradle_run() {
  local sample="${PWD##*/}"
  local language="${PWD%/*}"
  language="${language##*/}"
  local arg
  local -a tasks=()
  for arg in "$@"; do
    if [[ "${arg}" == :* ]]; then
      tasks+=(":${language}:${sample}${arg}")
    else
      tasks+=("${arg}")
    fi
  done
  (
    cd "${ZLINK_SAMPLES_ROOT}" || return 1
    zlink_sample_gradle_locked ./gradlew --no-daemon --no-parallel --max-workers=1 \
      "${tasks[@]}" --quiet
  )
}

app_bin() {
  local project="$1"
  local script="$2"
  echo "${project}/build/install/${script}/bin/${script}"
}

zlink_redis_wait_ready() {
  local container_id="$1"
  local timeout_seconds="${ZLINK_REDIS_READY_TIMEOUT_SECONDS:-60}"
  local deadline=$((SECONDS + timeout_seconds))

  while (( SECONDS < deadline )); do
    if timeout -k 2s 5s docker exec "${container_id}" redis-cli ping 2>/dev/null | grep -q '^PONG$'; then
      return 0
    fi
    sleep 1
  done

  printf 'Timed out waiting for Redis container %s to answer PING\n' "${container_id}" >&2
  return 1
}

zlink_redis_remove_by_id() {
  local container_id="$1"
  local docker_timeout_seconds="${ZLINK_RUNNER_REDIS_DOCKER_TIMEOUT_SECONDS}"

  [[ "${container_id}" =~ ^[0-9a-f]{12,64}$ ]] || return 1
  timeout -k 2s "${docker_timeout_seconds}s" docker rm -fv "${container_id}" \
    >/dev/null 2>&1
}

zlink_redis_remove_attempt() {
  local container_id="$1"
  local name="$2"
  if [[ ! "${container_id}" =~ ^[0-9a-f]{12,64}$ ]]; then
    container_id="$(timeout -k 2s 5s docker inspect --type container \
      -f '{{.Id}}' "${name}" 2>/dev/null || true)"
  fi
  if [[ "${container_id}" =~ ^[0-9a-f]{12,64}$ ]]; then
    zlink_redis_remove_by_id "${container_id}" || true
  fi
}

zlink_redis_start_scoped() {
  local scope="$1"
  local image="${2:-${ZLINK_REDIS_IMAGE:-redis:7.2-alpine}}"
  local docker_timeout_seconds="${ZLINK_CONTAINER_SETUP_SECONDS}"
  local run_id="${ZLINK_REDIS_RUN_ID:-$$}"
  zlink_sample_require_port_pool || return 1

  local range_size=$((ZLINK_SAMPLE_LOCATION_PORT_MAX - ZLINK_SAMPLE_LOCATION_PORT_MIN + 1))
  local start_offset=$((RANDOM % range_size))
  local offset host_port name create_output create_status container_id shell_pid
  local start_output start_status running published_port
  # The PID of this subshell; `$$` is the script's PID in every subshell.
  shell_pid="$(exec sh -c 'echo "${PPID}"')"
  for ((offset=0; offset<range_size; offset++)); do
    host_port=$((ZLINK_SAMPLE_LOCATION_PORT_MIN + (start_offset + offset) % range_size))
    if ! zlink_sample_reserve_ports_in_range 1 "${host_port}" "${host_port}" \
        >/dev/null 2>&1; then
      continue
    fi
    name="${scope}-${run_id}-${shell_pid}-${RANDOM}-${host_port}"

    set +e
    create_output="$(timeout -k 2s "${docker_timeout_seconds}s" docker create \
      --name "${name}" \
      --tmpfs /data \
      -p "127.0.0.1:${host_port}:6379" \
      "${image}" 2>&1)"
    create_status="$?"
    set -e
    # Not awk: mawk (Ubuntu/Debian's default /usr/bin/awk) has no {n,m}
    # interval expressions, so `/^[0-9a-f]{12,64}$/` silently never matches
    # there and this scrape always comes back empty. grep -E works on both.
    container_id="$(printf '%s\n' "${create_output}" | grep -Ex '[0-9a-f]{12,64}' | head -n 1 || true)"
    if [[ "$create_status" == 124 || "$create_status" == 137 ]]; then
      printf 'Container create did not finish within %s seconds (exit=%s)\n' \
        "$docker_timeout_seconds" "$create_status" >&2
      zlink_redis_remove_attempt "$container_id" "$name"
      return "$create_status"
    fi
    if [[ "${create_status}" != "0" || -z "${container_id}" ]]; then
      zlink_redis_remove_attempt "${container_id}" "${name}"
      if grep -Eqi 'address already in use|port is already allocated|failed to bind host port' \
          <<<"${create_output}"; then
        continue
      fi
      printf 'Failed to create Redis container %s (docker status %s)\n%s\n' \
        "${name}" "${create_status}" "${create_output}" >&2
      return 1
    fi

    set +e
    start_output="$(timeout -k 2s "${docker_timeout_seconds}s" docker start "${container_id}" 2>&1)"
    start_status="$?"
    set -e
    if [[ "$start_status" == 124 || "$start_status" == 137 ]]; then
      printf 'Container start did not finish within %s seconds (exit=%s)\n' \
        "$docker_timeout_seconds" "$start_status" >&2
      zlink_redis_remove_attempt "$container_id" "$name"
      return "$start_status"
    fi
    running="$(timeout -k 2s 5s docker inspect -f '{{.State.Running}}' "${container_id}" 2>/dev/null || true)"
    published_port="$(timeout -k 2s 5s docker inspect \
      -f '{{(index (index .NetworkSettings.Ports "6379/tcp") 0).HostPort}}' \
      "${container_id}" 2>/dev/null || true)"
    if [[ "${running}" != "true" || "${published_port}" != "${host_port}" ]]; then
      zlink_redis_remove_by_id "${container_id}" || true
      if [[ "${running}" != "true" ]] \
          && grep -Eqi 'address already in use|port is already allocated|failed to bind host port' \
          <<<"${start_output}"; then
        continue
      fi
      printf 'Failed to verify Redis container %s (docker status %s, running=%s, published=%s, expected=%s)\n%s\n' \
        "${name}" "${start_status}" "${running}" "${published_port}" "${host_port}" \
        "${start_output}" >&2
      return 1
    fi
    if ! zlink_redis_wait_ready "${container_id}"; then
      zlink_redis_remove_by_id "${container_id}" || true
      return 1
    fi
    printf '%s' "${container_id}"
    return 0
  done

  printf 'No bindable Redis host port remained in %s-%s for %s.\n' \
    "${ZLINK_SAMPLE_LOCATION_PORT_MIN}" "${ZLINK_SAMPLE_LOCATION_PORT_MAX}" "${scope}" >&2
  return 1
}

zlink_redis_host_port() {
  local container_id="$1"
  local host_port
  host_port="$(timeout -k 2s 5s docker inspect \
    -f '{{(index (index .NetworkSettings.Ports "6379/tcp") 0).HostPort}}' \
    "${container_id}" 2>/dev/null || true)"
  if [[ -z "${host_port}" ]]; then
    printf 'Failed to inspect Redis host port for container %s\n' "${container_id}" >&2
    return 1
  fi
  printf '%s\n' "${host_port}"
}

zlink_redis_endpoint() {
  local container_id="$1"
  local host_port
  host_port="$(zlink_redis_host_port "${container_id}")"
  printf '127.0.0.1:%s\n' "${host_port}"
}

zlink_redis_start_scoped_assign() {
  local container_var="$1"
  local host_port_var="$2"
  shift 2

  local container_id host_port
  container_id="$(zlink_redis_start_scoped "$@")" || return $?
  if ! host_port="$(zlink_redis_host_port "${container_id}")"; then
    zlink_redis_remove_by_id "${container_id}" || true
    return 1
  fi

  printf -v "${container_var}" '%s' "${container_id}"
  printf -v "${host_port_var}" '%s' "${host_port}"
}
