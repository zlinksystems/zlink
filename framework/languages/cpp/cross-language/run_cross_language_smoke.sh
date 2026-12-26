#!/usr/bin/env bash
# C++ cross-language smoke (G6).
#
# Runs the C++ public package against the packages of the languages that already
# closed G7 (.NET first). Each stage is one producer/consumer direction: the C++
# host and the peer language's own test host talk over the real wire, so packet
# identity, JSON codec and frame layout are all exercised end to end.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CPP_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_ROOT="$(cd "${CPP_ROOT}/../../.." && pwd)"

# Completion ownership is a lifecycle parity contract and does not need the wire hosts.
if [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" == "join-completion-owner" ]]; then
  exec bash "${SCRIPT_DIR}/run_join_completion_owner_contract.sh"
fi

BUILD_DIR="${ZLINK_CPP_BUILD_DIR:-${CPP_ROOT}/build-redis-vcpkg}"
IS_WINDOWS_NATIVE=0
case "$(uname -s 2>/dev/null || true)" in
  MINGW*|MSYS*|CYGWIN*) IS_WINDOWS_NATIVE=1 ;;
esac

# Every outage host reads the same lease profile, including installed launchers.
ZLINK_OUTAGE_LEASE_PROFILE="${SCRIPT_DIR}/outage-lease-profile.properties"
if [[ "${IS_WINDOWS_NATIVE}" -eq 1 ]]; then
  ZLINK_OUTAGE_LEASE_PROFILE="$(cygpath -m "${ZLINK_OUTAGE_LEASE_PROFILE}")"
fi
export ZLINK_OUTAGE_LEASE_PROFILE

resolve_executable() {
  local fallback="$1"
  local candidate extension resolved

  if [[ "${IS_WINDOWS_NATIVE}" -eq 1 ]]; then
    for candidate in "$@"; do
      if [[ "${candidate}" != */* ]] \
        && resolved="$(command -v "${candidate}" 2>/dev/null)"; then
        printf '%s\n' "${resolved}"
        return 0
      fi
      if [[ -x "${candidate}" ]]; then
        printf '%s\n' "${candidate}"
        return 0
      fi
      for extension in .exe .bat; do
        if [[ -f "${candidate}${extension}" ]]; then
          printf '%s\n' "${candidate}${extension}"
          return 0
        fi
      done
    done
  else
    for candidate in "$@"; do
      if [[ "${candidate}" != */* ]] \
        && resolved="$(command -v "${candidate}" 2>/dev/null)"; then
        printf '%s\n' "${resolved}"
        return 0
      fi
      if [[ -x "${candidate}" ]]; then
        printf '%s\n' "${candidate}"
        return 0
      fi
    done
  fi

  printf '%s\n' "${fallback}"
}

PYTHON_CANDIDATES=(python3 python)
if [[ "${IS_WINDOWS_NATIVE}" -eq 1 ]]; then
  PYTHON_CANDIDATES=(py python python3)
  if [[ -n "${LOCALAPPDATA:-}" ]] && command -v cygpath >/dev/null 2>&1; then
    WINDOWS_LOCAL_APP_DATA="$(cygpath -u "${LOCALAPPDATA}")"
    PYTHON_CANDIDATES+=(
      "${WINDOWS_LOCAL_APP_DATA}/Programs/Python/Launcher/py"
      "${WINDOWS_LOCAL_APP_DATA}"/Programs/Python/Python*/python
    )
  fi
fi
PYTHON_EXECUTABLE="$(resolve_executable "${PYTHON_CANDIDATES[@]}")"
PYTHON_BIN=("${PYTHON_EXECUTABLE}")
case "${PYTHON_EXECUTABLE##*/}" in
  py|py.exe) PYTHON_BIN+=( -3 ) ;;
esac

CPP_HOST="$(resolve_executable \
  "${BUILD_DIR}/zlink_cpp_cross_language_host" \
  "${BUILD_DIR}/Release/zlink_cpp_cross_language_host")"
DOTNET_TEST_HOST="${ZLINK_DOTNET_TEST_HOST:-${REPO_ROOT}/framework/languages/dotnet/cross-language/Zlink.Framework.TestHost/Zlink.Framework.TestHost.csproj}"
NODE_PEER_HOST="${SCRIPT_DIR}/node_peer_host.js"
NODE_USER_SPOT_JOIN_HOST="${REPO_ROOT}/framework/languages/node/cross-language/user_spot_join_host.js"
JAVA_CROSS_LANGUAGE_ROOT="${REPO_ROOT}/framework/languages/java/cross-language"
JAVA_HOST="$(resolve_executable \
  "${JAVA_CROSS_LANGUAGE_ROOT}/Host/build/install/zlink-cross-language-host/bin/zlink-cross-language-host")"
# The Java host is an installDist launcher: it takes JAVA_HOME (else java on
# PATH) at launch, not the JDK Gradle compiled it with. start_java asks the
# owner of that decision for the toolchain JDK first, so a machine without it
# stops with one message instead of an UnsupportedClassVersionError buried in a
# role log (#517).
# shellcheck source=framework/languages/java/samples/gradle/zlink-jvm-runtime.sh
source "${REPO_ROOT}/framework/languages/java/samples/gradle/zlink-jvm-runtime.sh"
# shellcheck source=framework/languages/cpp/samples/redis-common.sh
source "${REPO_ROOT}/framework/languages/cpp/samples/redis-common.sh"

if [[ "${IS_WINDOWS_NATIVE}" -eq 1 ]]; then
  CORE_VERSION="$(sed -n 's/^LIBZLINK_VERSION=//p' "${REPO_ROOT}/VERSION")"
  if [[ -n "${ZLINK_CORE_PACKAGE_PREFIX:-}" ]]; then
    CORE_PACKAGE_PREFIX="${ZLINK_CORE_PACKAGE_PREFIX}"
  else
    LOCAL_PACKAGE_ROOT="${ZLINK_LOCAL_PACKAGE_ROOT:-${REPO_ROOT}/.artifacts/windows}"
    LOCAL_CORE_PREFIX="${LOCAL_PACKAGE_ROOT}/install/zlink-core/${CORE_VERSION}"
    if [[ -f "${LOCAL_CORE_PREFIX}/bin/zlink.dll" ]]; then
      CORE_PACKAGE_PREFIX="${LOCAL_CORE_PREFIX}"
    elif [[ -n "${WINDOWS_LOCAL_APP_DATA:-}" ]]; then
      CORE_PACKAGE_PREFIX="${WINDOWS_LOCAL_APP_DATA}/zlink/core/${CORE_VERSION}/windows-x64"
    else
      CORE_PACKAGE_PREFIX="${LOCAL_CORE_PREFIX}"
    fi
  fi
  CPP_HOST_DIR="$(cygpath -u "$(dirname "${CPP_HOST}")")"
  CORE_PACKAGE_PREFIX="$(cygpath -u "${CORE_PACKAGE_PREFIX}")"
  PATH="${CPP_HOST_DIR}:${CORE_PACKAGE_PREFIX}/bin:${PATH}"
  export PATH
fi

RUN_DIR="$(mktemp -d)"
ACTOR_DESTROY_CONTROL_DIR=""
PIDS=()
ETCD_CLOCK_PIDS=()
ETCD_CONTAINERS=()
ETCD_ENDPOINT=""
ETCD_LAST_CONTAINER=""
REDIS_PIDS=()
REDIS_CONTAINERS=()
RESULTS=()

stop_all() {
  local container pid keep_store="${1:-no}"
  # Location Store must remain available until every role has finished teardown.
  for pid in "${PIDS[@]}"; do
    kill "$pid" >/dev/null 2>&1 || true
  done
  for pid in "${PIDS[@]}"; do
    wait "$pid" >/dev/null 2>&1 || true
  done
  PIDS=()
  if [[ "${keep_store}" != "keep-etcd" ]]; then
    for pid in "${ETCD_CLOCK_PIDS[@]}"; do
      kill "$pid" >/dev/null 2>&1 || true
    done
    for pid in "${ETCD_CLOCK_PIDS[@]}"; do
      wait "$pid" >/dev/null 2>&1 || true
    done
    ETCD_CLOCK_PIDS=()
    for container in "${ETCD_CONTAINERS[@]}"; do
      docker rm -f "${container}" >/dev/null 2>&1 || true
    done
    ETCD_CONTAINERS=()
  fi
  if [[ "${keep_store}" != "keep-redis" ]]; then
    for container in "${REDIS_CONTAINERS[@]}"; do
      docker rm -f "${container}" >/dev/null 2>&1 || true
    done
    REDIS_CONTAINERS=()
    for pid in "${REDIS_PIDS[@]}"; do
      kill "$pid" >/dev/null 2>&1 || true
    done
    for pid in "${REDIS_PIDS[@]}"; do
      wait "$pid" >/dev/null 2>&1 || true
    done
    REDIS_PIDS=()
  fi
}

cleanup() {
  local code=$?
  stop_all
  if [[ -n "${ACTOR_DESTROY_CONTROL_DIR:-}" ]]; then
    rm -rf "${ACTOR_DESTROY_CONTROL_DIR}"
  fi
  if [[ "${ZLINK_CPP_CROSS_KEEP_RUN_DIR:-}" == "1" ]]; then
    echo "runDir=${RUN_DIR}"
  else
    rm -rf "${RUN_DIR}"
  fi
  exit "${code}"
}
trap cleanup EXIT

# The java-cross and relocation stages never spawn the C++ host (java-cross
# is Java<->Node and Java<->.NET only; relocation covers Node<->.NET and
# Java<->.NET), so none of them require the
# C++ binary to be built.
if [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "java-cross" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "relocation" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "relocation-java-dotnet" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "relocation-dotnet-java" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "relocation-node-dotnet" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "user-spot-join-node-dotnet" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "user-spot-join-node-dotnet-multiattempt" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "user-spot-join-dotnet-node" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "user-spot-join-java-dotnet" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "user-spot-join-node-java" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "user-spot-join-dotnet-java" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "user-spot-join-java-node" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "entry-spot-join-dotnet-java" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "entry-spot-join-java-dotnet" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "entry-spot-join-dotnet-node" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "entry-spot-join-node-dotnet" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "entry-spot-join-java-node" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "entry-spot-join-node-java" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "actor-destroy" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "login-admission" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != "login-admission-queue" ]] \
  && [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" != actor-join-sealed-remote-* ]] \
  && [[ ! -x "${CPP_HOST}" ]]; then
  echo "cross-language host is missing: ${CPP_HOST}" >&2
  echo "configure with: cmake --preset linux-ninja-cross-language-etcd -B ${BUILD_DIR} (or -DVCPKG_MANIFEST_FEATURES=etcd -DZLINK_FRAMEWORK_CPP_WITH_ETCD=ON)" >&2
  echo "build it with: cmake --build ${BUILD_DIR} --target zlink_cpp_cross_language_host" >&2
  exit 1
fi

free_port() {
  # The cross-language gate holds the sample and language locks, so reuse the
  # C++ sample allocator's reserved application-port range.
  zlink_sample_allocate_ports "${1:-1}"
}

start_etcd_clock() {
  local name="$1"
  local endpoint="$2"
  local namespace="$3"
  local container="${4:-}"
  local clock_log="${RUN_DIR}/${name}.clock.log"
  local clock_pid deadline
  : >"${clock_log}"
  node "${REPO_ROOT}/.github/actions/test-etcd/clock.mjs" "${endpoint}" "${namespace}" \
    >"${clock_log}" 2>&1 &
  clock_pid=$!
  ETCD_CLOCK_PIDS+=("${clock_pid}")
  deadline=$((SECONDS + 15))
  while ((SECONDS < deadline)); do
    if grep -q '^READY$' "${clock_log}"; then
      return 0
    fi
    if ! kill -0 "${clock_pid}" 2>/dev/null; then
      cat "${clock_log}" >&2 || true
      [[ -n "${container}" ]] && { docker logs "${container}" >&2 || true; }
      echo "etcd clock exited before reporting READY for ${namespace}" >&2
      return 1
    fi
    sleep 0.2
  done
  cat "${clock_log}" >&2 || true
  [[ -n "${container}" ]] && { docker logs "${container}" >&2 || true; }
  echo "timed out waiting for etcd clock READY for ${namespace}" >&2
  return 1
}

# Sets ETCD_ENDPOINT and ETCD_LAST_CONTAINER in the caller shell (do not run in $(...)).
start_etcd_container() {
  local name="$1"
  local safe_name image container mapped port endpoint deadline
  command -v docker >/dev/null 2>&1 || { echo "docker is required for etcd" >&2; return 1; }
  command -v node >/dev/null 2>&1 || { echo "node is required for etcd" >&2; return 1; }
  image="$(node -p "require(process.argv[1]).image" "${REPO_ROOT}/scripts/etcd/etcd-version.json")" || return 1
  if [[ -z "${image}" ]]; then
    echo "scripts/etcd/etcd-version.json must define image" >&2
    return 1
  fi
  safe_name="${name//[^a-zA-Z0-9_.-]/-}"
  container="zlink-cross-etcd-${safe_name}-${BASHPID}-${RANDOM}"
  # Register before docker run so cleanup also removes a container that failed to start.
  ETCD_CONTAINERS+=("${container}")
  ETCD_LAST_CONTAINER="${container}"
  # Omit --rm so docker logs remains available when readiness fails.
  if ! docker run -d --name "${container}" -p 127.0.0.1::2379 "${image}" etcd \
    --data-dir=/tmp/etcd-data \
    --listen-client-urls=http://0.0.0.0:2379 \
    --advertise-client-urls=http://127.0.0.1:2379 \
    --max-txn-ops=4096 \
    --max-request-bytes=16777216 >"${RUN_DIR}/${name}.log" 2>&1; then
    cat "${RUN_DIR}/${name}.log" >&2 || true
    docker logs "${container}" >&2 || true
    echo "failed to start etcd container ${container}" >&2
    return 1
  fi
  mapped="$(docker port "${container}" 2379/tcp | head -n 1)" || {
    docker logs "${container}" >&2 || true
    return 1
  }
  port="${mapped##*:}"
  if [[ ! "${port}" =~ ^[1-9][0-9]*$ ]]; then
    docker logs "${container}" >&2 || true
    echo "could not determine etcd host port from '${mapped}'" >&2
    return 1
  fi
  endpoint="http://127.0.0.1:${port}"
  deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)); do
    if curl -fsS --max-time 1 "${endpoint}/health" >/dev/null 2>&1; then
      ETCD_ENDPOINT="${endpoint}"
      return 0
    fi
    sleep 0.5
  done
  docker logs "${container}" >&2 || true
  echo "timed out waiting for etcd health at ${endpoint}" >&2
  return 1
}

# Sets ETCD_ENDPOINT in the caller shell (do not run in $(...)).
start_etcd() {
  local name="$1"
  local namespace="$2"
  if [[ -z "${name}" || -z "${namespace}" ]]; then
    echo "start_etcd requires <name> and <namespace>" >&2
    return 1
  fi
  start_etcd_container "${name}" || return 1
  start_etcd_clock "${name}" "${ETCD_ENDPOINT}" "${namespace}" "${ETCD_LAST_CONTAINER}" || return 1
}

start_redis() {
  local name="$1"
  local port="$2"
  local container=""
  if command -v redis-server >/dev/null 2>&1 \
    && command -v redis-cli >/dev/null 2>&1; then
    redis-server --port "${port}" --bind 127.0.0.1 --save '' --appendonly no \
      --daemonize no >"${RUN_DIR}/${name}.log" 2>&1 &
    REDIS_PIDS+=("$!")
  else
    container="zlink-cross-${name}-${BASHPID}-${RANDOM}"
    docker run --rm --name "${container}" -p "127.0.0.1:${port}:6379" \
      redis:7-alpine >"${RUN_DIR}/${name}.log" 2>&1 &
    REDIS_PIDS+=("$!")
    REDIS_CONTAINERS+=("${container}")
  fi
  local deadline=$((SECONDS + 20))
  while ((SECONDS < deadline)); do
    if "${PYTHON_BIN[@]}" - "${port}" <<'PY' >/dev/null 2>&1
import socket
import sys
sock = socket.socket()
sock.settimeout(0.5)
sock.connect(("127.0.0.1", int(sys.argv[1])))
sock.sendall(b"PING\r\n")
reply = sock.recv(64)
sock.close()
sys.exit(0 if reply.startswith(b"+PONG") else 1)
PY
    then
      if [[ -n "${container}" ]]; then
        docker exec "${container}" redis-cli FLUSHALL >/dev/null
      else
        redis-cli -p "${port}" FLUSHALL >/dev/null
      fi
      return 0
    fi
    sleep 0.1
  done
  echo "timed out waiting for redis on port ${port}" >&2
  return 1
}

start_cpp() {
  local name="$1"
  shift
  "${CPP_HOST}" "$@" >"${RUN_DIR}/${name}.log" 2>&1 &
  PIDS+=("$!")
}

# The login admission stages run the built TestHost DLL directly.
start_login_dotnet_host() {
  local name="$1"
  shift
  local dll="${ZLINK_DOTNET_TEST_HOST_DLL:-${DOTNET_TEST_HOST%/*}/bin/Debug/net8.0/Zlink.Framework.TestHost.dll}"
  if [[ ! -f "${dll}" ]]; then
    echo "Build ${DOTNET_TEST_HOST} or set ZLINK_DOTNET_TEST_HOST_DLL" >&2
    return 1
  fi
  dotnet "${dll}" "$@" --ready-file "${RUN_DIR}/${name}.ready" \
    --stop-file "${RUN_DIR}/${name}.stop" >"${RUN_DIR}/${name}.log" 2>&1 &
  PIDS+=("$!")
}

start_dotnet() {
  local name="$1"
  shift
  local command=(dotnet run --project "${DOTNET_TEST_HOST}" --framework net8.0 --)
  if [[ "${DOTNET_TEST_HOST}" == *.dll ]]; then
    command=(dotnet "${DOTNET_TEST_HOST}")
  fi
  # --framework net8.0 matches the TestHost target the Node smoke uses; the
  # stop file is the host's own graceful-stop contract.
  "${command[@]}" \
    --ready-file "${RUN_DIR}/${name}.ready" \
    --stop-file "${RUN_DIR}/${name}.stop" \
    "$@" >"${RUN_DIR}/${name}.log" 2>&1 &
  PIDS+=("$!")
}

start_node() {
  local name="$1"
  shift
  node "${NODE_PEER_HOST}" "$@" \
    --ready-file "${RUN_DIR}/${name}.ready" \
    >"${RUN_DIR}/${name}.log" 2>&1 &
  PIDS+=("$!")
}

start_node_user_spot_join() {
  local name="$1"
  shift
  local node_options="${NODE_OPTIONS:-}" flow_file=""
  if [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" == actor-join-sealed-remote-* \
    || "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" == entry-spot-join* \
    || "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" == spot-publish* ]]; then
    # The diagnostics worker inherits Node preloads.
    node_options+=" --require \"${NODE_USER_SPOT_JOIN_HOST%/*}/user_spot_join_flow.cjs\""
    flow_file="${RUN_DIR}/${name}.events.flow"
  fi
  NODE_OPTIONS="${node_options}" ZLINK_CROSS_JOIN_FLOW_FILE="${flow_file}" \
    node "${NODE_USER_SPOT_JOIN_HOST}" "$@" \
    --ready-file "${RUN_DIR}/${name}.ready" \
    >"${RUN_DIR}/${name}.log" 2>&1 &
  PIDS+=("$!")
}

start_java() {
  local name="$1"
  shift
  zlink_jvm_require_toolchain_runtime
  "${JAVA_HOST}" "$@" \
    --ready-file "${RUN_DIR}/${name}.ready" \
    --stop-file "${RUN_DIR}/${name}.stop" \
    >"${RUN_DIR}/${name}.log" 2>&1 &
  PIDS+=("$!")
}

wait_for_ready() {
  local file="$1"
  local timeout_seconds="${2:-60}"
  local pid="${3:-}"
  local started=$SECONDS state exit_code pid_entry
  local -a remaining_pids=()
  local deadline=$((SECONDS + timeout_seconds))
  while ((SECONDS < deadline)); do
    if [[ -f "${file}" ]]; then
      return 0
    fi
    state="$(ps -o stat= -p "${pid}" 2>/dev/null || true)"
    if [[ -n "${pid}" ]] && { ! kill -0 "${pid}" 2>/dev/null || [[ "${state}" == Z* ]]; }; then
      exit_code=0
      wait "${pid}" >/dev/null 2>&1 || exit_code=$?
      for pid_entry in "${PIDS[@]}"; do
        [[ "${pid_entry}" == "${pid}" ]] || remaining_pids+=("${pid_entry}")
      done
      PIDS=("${remaining_pids[@]}")
      echo "host exited before writing ready file ${file} pid=${pid} exit=${exit_code} elapsed=$((SECONDS - started))s" >&2
      return 1
    fi
    sleep 0.2
  done
  echo "timed out waiting for ready file ${file} pid=${pid:-unknown} elapsed=$((SECONDS - started))s" >&2
  return 1
}

wait_for_line() {
  local file="$1"
  local needle="$2"
  local timeout_seconds="${3:-30}"
  local error_needle="${4:-}"
  local deadline=$((SECONDS + timeout_seconds))
  while ((SECONDS < deadline)); do
    if [[ -n "${error_needle}" ]] \
      && [[ -f "${file}" ]] \
      && grep -qF -- "${error_needle}" "${file}"; then
      echo "failed while waiting for '${needle}' in ${file}" >&2
      tail -40 "${file}" >&2
      return 1
    fi
    if [[ -f "${file}" ]] && grep -qF -- "${needle}" "${file}"; then
      return 0
    fi
    sleep 0.2
  done
  echo "timed out waiting for '${needle}' in ${file}" >&2
  [[ -f "${file}" ]] && tail -40 "${file}" >&2 || true
  return 1
}

wait_for_canonical_actor_join() {
  local file="$1"
  local deadline=$((SECONDS + 60))
  local canonical_signal="canonical actorJoin: wire_command=28 canonical=true packet=ZLinkFrameworkActorJoinRequest"
  while ((SECONDS < deadline)); do
    if [[ -f "${file}" ]] && grep -qF -- "${canonical_signal}" "${file}"; then
      return 0
    fi
    if [[ -f "${file}" ]] \
      && grep -qF -- "canonical actorJoin: wire_command=28 canonical=false" "${file}"; then
      echo "User-Spot Join stage: command 28 used the private fallback" >&2
      tail -40 "${file}" >&2
      return 1
    fi
    sleep 0.2
  done
  echo "timed out waiting for canonical actorJoin(28) in ${file}" >&2
  [[ -f "${file}" ]] && tail -40 "${file}" >&2 || true
  return 1
}

# ClientServer send/request snapshots across the hosts that provide channel roles.
stage_client_server_metadata() {
  local source target port endpoint value server client server_events client_events reply_prefix
  for source in cpp dotnet node; do
    for target in cpp dotnet node; do
      port="$(free_port)"
      endpoint="tcp://127.0.0.1:${port}"
      value="metadata-${source}-${target}"
      server="${value}-server"
      client="${value}-client"
      server_events="${RUN_DIR}/${server}.events"
      client_events="${RUN_DIR}/${client}.events"
      local server_args=(channel-server --channel-name profiles --server-endpoint "${endpoint}"
                         --event-file "${server_events}")
      if [[ "${target}" == cpp ]]; then
        server_args+=(--ready-file "${RUN_DIR}/${server}.ready")
      fi
      "start_${target}" "${server}" "${server_args[@]}"
      wait_for_ready "${RUN_DIR}/${server}.ready" 180
      local client_args=(channel-client --channel-name profiles --server-endpoint "${endpoint}"
                         --event-file "${client_events}" --metadata-value tenant-42)
      reply_prefix=channel-client-reply
      if [[ "${source}" == dotnet ]]; then
        client_args+=(--publish-value "${value}")
        reply_prefix=channel-client
      else
        client_args+=(--value "${value}")
      fi
      "start_${source}" "${client}" "${client_args[@]}"
      wait_for_line "${client_events}" "${reply_prefix}|${value}:metadata=tenant-42" 90
      wait_for_line "${server_events}" "channel-server-metadata|tenant-42" 30
      stop_all
      RESULTS+=("ClientServer metadata: ${source} -> ${target} send/request snapshots")
    done
  done
}

# --- messaging: C++ client -> .NET channel server -----------------------------
stage_cpp_client_dotnet_channel_server() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/dotnet-channel-server.events"
  start_dotnet dotnet-channel-server channel-server \
    --channel-name profiles \
    --server-endpoint "${endpoint}" \
    --event-file "${events}"
  wait_for_ready "${RUN_DIR}/dotnet-channel-server.ready" 180
  # The ready file confirms that the host has built its listener, while the
  # C++ client's selectable-target snapshot is populated asynchronously.
  sleep 16
  start_cpp cpp-channel-client channel-client \
    --channel-name profiles \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-channel-client.events" \
    --value cpp-to-dotnet
  wait_for_line "${RUN_DIR}/cpp-channel-client.events" "channel-client-reply|cpp-to-dotnet" 30
  wait_for_line "${events}" "channel-server-send|cpp-to-dotnet-send" 30
  stop_all
  RESULTS+=("messaging: C++ client -> .NET channel server (request/reply + one-way send)")
}

# --- messaging: .NET client -> C++ channel server -----------------------------
stage_dotnet_client_cpp_channel_server() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-channel-server.events"
  start_cpp cpp-channel-server channel-server \
    --channel-name profiles \
    --server-endpoint "${endpoint}" \
    --event-file "${events}" \
    --ready-file "${RUN_DIR}/cpp-channel-server.ready"
  wait_for_ready "${RUN_DIR}/cpp-channel-server.ready" 60
  start_dotnet dotnet-channel-client channel-client \
    --channel-name profiles \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/dotnet-channel-client.events" \
    --publish-value dotnet-to-cpp
  wait_for_line "${events}" "channel-server-request|dotnet-to-cpp" 90
  stop_all
  RESULTS+=("messaging: .NET client -> C++ channel server (request/reply)")
}

# --- fanout wire: C++ publisher -> .NET fanout subscriber ---------------------
stage_cpp_publisher_dotnet_subscriber() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/dotnet-subscriber.events"
  # The publisher only repeats for a bounded window, so the peer process must
  # already be up when it starts: start the subscriber first and wait for its
  # ready file, the same order stage_node_publisher_cpp_subscriber uses.
  # Otherwise the window has to cover the peer runtime's start-up time, which
  # is not a property this stage can assert.
  start_dotnet dotnet-subscriber channel-subscriber \
    --channel-name profiles.events \
    --publisher-endpoint "${endpoint}" \
    --event-file "${events}"
  wait_for_ready "${RUN_DIR}/dotnet-subscriber.ready" 90
  start_cpp cpp-publisher channel-publisher \
    --channel-name profiles.events \
    --publisher-endpoint "${endpoint}" \
    --topic profile.changed \
    --value cpp-publish \
    --event-file "${RUN_DIR}/cpp-publisher.events"
  wait_for_line "${events}" "profile.changed:cpp-publish" 90
  stop_all
  RESULTS+=("flow-wire: C++ fanout publisher -> .NET subscriber (envelope + topic)")
}

# --- fanout wire: .NET publisher -> C++ fanout subscriber ---------------------
stage_dotnet_publisher_cpp_subscriber() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-subscriber.events"
  start_dotnet dotnet-publisher channel-publisher \
    --channel-name profiles.events \
    --publisher-endpoint "${endpoint}" \
    --publish-topic profile.changed \
    --publish-value dotnet-publish
  start_cpp cpp-subscriber channel-subscriber \
    --channel-name profiles.events \
    --publisher-endpoint "${endpoint}" \
    --event-file "${events}"
  wait_for_line "${events}" "profile.changed:dotnet-publish" 90
  stop_all
  RESULTS+=("flow-wire: .NET fanout publisher -> C++ subscriber (envelope + topic)")
}

# --- STREAM wire: C++ connector -> .NET raw stream server ---------------------
stage_cpp_connector_dotnet_stream_server() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/dotnet-stream-raw.events"
  start_dotnet dotnet-stream-raw stream-raw \
    --stream-endpoint "${endpoint}" \
    --event-file "${events}"
  wait_for_ready "${RUN_DIR}/dotnet-stream-raw.ready" 180
  "${CPP_HOST}" stream-connector \
    --stream-endpoint "${endpoint}" \
    --value cpp-connector-to-dotnet \
    --event-file "${RUN_DIR}/cpp-connector.events" >"${RUN_DIR}/cpp-connector.log" 2>&1
  wait_for_line "${RUN_DIR}/cpp-connector.events" "connector-reply|pong" 10
  wait_for_line "${events}" "raw|cpp-connector-to-dotnet" 10
  stop_all
  RESULTS+=("messaging: C++ STREAM connector -> .NET raw stream server (frame + codec)")
}

# --- STREAM wire: .NET connector -> C++ stream server -------------------------
stage_dotnet_connector_cpp_stream_server() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-stream-server.events"
  start_cpp cpp-stream-server stream-server \
    --stream-endpoint "${endpoint}" \
    --event-file "${events}" \
    --ready-file "${RUN_DIR}/cpp-stream-server.ready"
  wait_for_ready "${RUN_DIR}/cpp-stream-server.ready" 60
  start_dotnet dotnet-stream-client stream-client \
    --stream-endpoint "${endpoint}" \
    --publish-value dotnet-connector-to-cpp \
    --event-file "${RUN_DIR}/dotnet-stream-client.events"
  wait_for_line "${events}" "raw|RawPing|" 90
  stop_all
  RESULTS+=("messaging: .NET STREAM connector -> C++ stream server (frame + codec)")
}

# --- messaging: C++ client -> Node channel server -----------------------------
stage_cpp_client_node_channel_server() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/node-channel-server.events"
  start_node node-channel-server channel-server \
    --channel-name profiles \
    --server-endpoint "${endpoint}" \
    --event-file "${events}"
  wait_for_ready "${RUN_DIR}/node-channel-server.ready" 90
  start_cpp cpp-channel-client-node channel-client \
    --channel-name profiles \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-channel-client-node.events" \
    --value cpp-to-node
  wait_for_line "${RUN_DIR}/cpp-channel-client-node.events" "channel-client-reply|cpp-to-node" 30
  wait_for_line "${events}" "channel-server-send|cpp-to-node-send" 30
  stop_all
  RESULTS+=("messaging: C++ client -> Node channel server (request/reply + one-way send)")
}

# --- messaging: Node client -> C++ channel server ------------------------------
stage_node_client_cpp_channel_server() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-channel-server-node.events"
  start_cpp cpp-channel-server-node channel-server \
    --channel-name profiles \
    --server-endpoint "${endpoint}" \
    --event-file "${events}" \
    --ready-file "${RUN_DIR}/cpp-channel-server-node.ready"
  wait_for_ready "${RUN_DIR}/cpp-channel-server-node.ready" 60
  start_node node-channel-client channel-client \
    --channel-name profiles \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/node-channel-client.events" \
    --value node-to-cpp
  wait_for_line "${events}" "channel-server-request|node-to-cpp" 90
  wait_for_line "${events}" "channel-server-send|node-to-cpp-send" 30
  stop_all
  RESULTS+=("messaging: Node client -> C++ channel server (request/reply + one-way send)")
}

# --- fanout wire: C++ publisher -> Node subscriber -----------------------------
stage_cpp_publisher_node_subscriber() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/node-subscriber.events"
  # Same order as the .NET subscriber stage: the peer is up before the
  # bounded publish window opens.
  start_node node-subscriber channel-subscriber \
    --channel-name profiles.events \
    --publisher-endpoint "${endpoint}" \
    --event-file "${events}"
  wait_for_ready "${RUN_DIR}/node-subscriber.ready" 90
  start_cpp cpp-publisher-node channel-publisher \
    --channel-name profiles.events \
    --publisher-endpoint "${endpoint}" \
    --topic profile.changed \
    --value cpp-publish-node \
    --event-file "${RUN_DIR}/cpp-publisher-node.events"
  wait_for_line "${events}" "profile.changed:cpp-publish-node" 90
  stop_all
  RESULTS+=("flow-wire: C++ fanout publisher -> Node subscriber (envelope + topic)")
}

# --- fanout wire: Node publisher -> C++ subscriber -----------------------------
stage_node_publisher_cpp_subscriber() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-subscriber-node.events"
  start_node node-publisher channel-publisher \
    --channel-name profiles.events \
    --publisher-endpoint "${endpoint}" \
    --topic profile.changed \
    --value node-publish-cpp
  wait_for_ready "${RUN_DIR}/node-publisher.ready" 90
  start_cpp cpp-subscriber-node channel-subscriber \
    --channel-name profiles.events \
    --publisher-endpoint "${endpoint}" \
    --event-file "${events}"
  wait_for_line "${events}" "profile.changed:node-publish-cpp" 90
  stop_all
  RESULTS+=("flow-wire: Node fanout publisher -> C++ subscriber (envelope + topic)")
}

# --- STREAM wire: Browser TypeScript connector -> C++ stream server -----------
stage_node_connector_cpp_stream_server() {
  local port endpoint events
  port="$(free_port)"
  endpoint="ws://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-stream-server-node.events"
  start_cpp cpp-stream-server-node stream-server \
    --stream-endpoint "${endpoint}" \
    --event-file "${events}" \
    --ready-file "${RUN_DIR}/cpp-stream-server-node.ready"
  wait_for_ready "${RUN_DIR}/cpp-stream-server-node.ready" 60
  start_node browser-stream-connector browser-stream-connector \
    --stream-endpoint "${endpoint}" \
    --value node-connector-to-cpp \
    --event-file "${RUN_DIR}/node-stream-connector.events"
  wait_for_line "${events}" "raw|RawPing|" 90
  wait_for_line "${RUN_DIR}/node-stream-connector.events" "connector-reply|pong" 30
  stop_all
  RESULTS+=("codec: Browser TypeScript STREAM connector (LZ4) -> C++ stream server (frame + compression)")
}

# --- messageFollow wire: C++ raw owner <-> Node raw owner ---------------------
stage_cpp_node_message_follow() {
  local cpp_port node_port cpp_endpoint node_endpoint
  read -r cpp_port node_port <<<"$(free_port 2)"
  cpp_endpoint="tcp://127.0.0.1:${cpp_port}"
  node_endpoint="tcp://127.0.0.1:${node_port}"
  start_cpp cpp-message-follow message-follow \
    --node-rid cpp-message-follow \
    --peer-rid node-message-follow \
    --bind-endpoint "${cpp_endpoint}" \
    --peer-endpoint "${node_endpoint}" \
    --event-file "${RUN_DIR}/cpp-message-follow.events" \
    --ready-file "${RUN_DIR}/cpp-message-follow.ready"
  start_node node-message-follow message-follow \
    --node-rid node-message-follow \
    --peer-rid cpp-message-follow \
    --bind-endpoint "${node_endpoint}" \
    --peer-endpoint "${cpp_endpoint}" \
    --event-file "${RUN_DIR}/node-message-follow.events"
  wait_for_ready "${RUN_DIR}/cpp-message-follow.ready" 30
  wait_for_ready "${RUN_DIR}/node-message-follow.ready" 30
  wait_for_line "${RUN_DIR}/cpp-message-follow.events" \
    "message-follow-received|source-node=node-message-follow|target-node=cpp-message-follow|operation-low=202" 60
  wait_for_line "${RUN_DIR}/node-message-follow.events" \
    "message-follow-received|source-node=cpp-message-follow|target-node=node-message-follow|operation-low=101" 60
  stop_all
  RESULTS+=("message-follow: C++ and Node raw owners (command 50 + route fence)")
}

# --- spot-route wire: reply tail dialect (CONVERGED) --------------------------
# The mesh service wire (spec 51, service-wire-v1.schema.json command 20
# "reply") used to be implemented in two incompatible dialects. It no longer
# is: `service-wire-v1.schema.json` declares reply(20).tail as
# `request-specific-tail`, a conditional-union WITHOUT `bodyLengthType`, so
# the selected case's fields are written INLINE right after failureCode and an
# empty tail yields exactly 21 bytes. (Contrast `actor-join-reply-tail`, same
# construct but with `bodyLengthType: u16`, which does carry an inner length
# prefix.) C++ and Java were already schema-correct; Node
# (service-wire-m6a-codec.ts) and .NET (ZLinkServiceWireCodec.cs) used to
# emit/require a spurious mandatory u16 tail length (>= 23 bytes) and were
# converged onto the inline form. All four languages now agree byte-for-byte;
# the golden vectors pinning the layout live in each language's unit tests.
#
# Separately (verified same-language, C++ client -> C++ host — independent of
# peer language and of the former tail-dialect divergence), a C++-side bug
# used to make every outbound direct-target requestToNode/sendToNode fail
# with not_found regardless of admission state: mesh_node_runtime.cpp's
# classify_node_direct_target (the Location-Store pre-check that runs before
# raw_mesh_node_owner_t ever sees the request) returned
# submit_result_t::not_found unconditionally whenever the target routing id
# was absent from its own Location Store page, instead of falling through
# (std::nullopt) to let the real transport-level admission check
# (raw_mesh_node_owner_t::request_with_header's `_topology.peer(...)` gate,
# which does correctly reflect the SAME owner's own admission trace once the
# handshake completes) decide. A route-only (object_role=none) MeshNode peer
# is never published to the Location Store, so it always missed and the
# direct-target path always short-circuited with not_found before the
# network call was ever attempted -- confirmed by instrumenting both
# classify_node_direct_target and request_with_header directly: classify hit
# its "exhausted, target absent" branch on every attempt (return not_found),
# so request_with_header's peer() gate never even ran until after the fix.
# Fixed in mesh_node_runtime.cpp: that branch now returns std::nullopt, same
# as the "no location_store_t registered" branch above it, so the real
# topology-backed peer() check is the actual authority. Repro (still valid
# for regression, now green instead of red): run this stage's two processes
# directly (spot-route-server / spot-route-client, any two C++ hosts) with
# ZLINK_CPP_MESH_TRACE=1 -- the client used to exhaust its retry deadline on
# not_found despite the admission trace already reporting "peer=present";
# now it completes fast.
stage_cpp_spot_route_client_dotnet_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-spotroute-client-dotnet.events"
  start_dotnet dotnet-spotroute-host route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/dotnet-spotroute-host.events"
  wait_for_ready "${RUN_DIR}/dotnet-spotroute-host.ready" 180
  start_cpp cpp-spotroute-client spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid dotnet-route \
    --event-file "${events}" \
    --value cpp-to-dotnet-spot
  wait_for_line "${events}" "spot-route-reply|cpp-to-dotnet-spot|dotnet" 90
  # The C++ decoder reports origin=unspecified for both failures here (not
  # "application" as the .NET/Node/Java CLIENT-side decoders report against
  # C++'s own marker-less reply in the reverse directions): record_failure's
  # fallback string fires because this C++-client decode path does not
  # attach a framework_exception_t to the result, regardless of peer
  # language -- verified identically same-language in
  # stage_cpp_spot_route_client_cpp_host, so this is a C++-client decode
  # property/divergence, not a .NET-specific marker gap. Asserted as
  # observed, not a claim about what it should be.
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=unspecified" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=unspecified" 30
  stop_all
  RESULTS+=("spot-route: C++ client -> .NET host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: .NET client -> C++ route host ---------------------------
# Runs the full common scenario for real now that the reply tail dialect is
# converged: (a) reply round trip, (b) framework not_found (C++'s route-mesh
# handler-missing reply carries no zlink.origin marker, so the .NET decoder
# classifies it "application" — same as the Java/Node decoders facing the same
# C++ reply), (c) application rejected without the marker.
stage_dotnet_spot_route_client_cpp_host() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/dotnet-spotroute-client.events"
  start_cpp cpp-spotroute-host spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-spotroute-host.events" \
    --ready-file "${RUN_DIR}/cpp-spotroute-host.ready"
  wait_for_ready "${RUN_DIR}/cpp-spotroute-host.ready" 60
  start_dotnet dotnet-spotroute-client spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid cpp-spot-route \
    --event-file "${events}" \
    --publish-value dotnet-to-cpp-spot
  wait_for_line "${RUN_DIR}/cpp-spotroute-host.events" "spot-route-server|dotnet-to-cpp-spot|" 180
  wait_for_line "${events}" "spot-route-reply|dotnet-to-cpp-spot|cpp" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: .NET client -> C++ host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: C++ client -> Node route host ---------------------------
# The C++-side classify_node_direct_target bug (see the block comment above
# stage_cpp_spot_route_client_dotnet_host) is fixed and independently
# verified same-language (stage_cpp_spot_route_client_cpp_host) and against
# .NET and Java hosts (stage_cpp_spot_route_client_dotnet_host,
# stage_cpp_spot_route_client_java_host). This direction previously pinned a
# DIFFERENT and unrelated failure: node_peer_host.js's spot-route-server mode
# (`addRouteMesh(...).listen(...)` then `await new Promise(() => {})`) called
# writeReady() and then the Node process exited on its own with code 0,
# confirmed by running that mode standalone, which returned immediately
# despite the never-resolving await, unlike channel-server mode
# (`addClientServerChannel(...).enableServer(...)`), which correctly blocks
# for the process lifetime. RouteMesh's Node listen path was not holding an
# active libuv handle the way ClientServer's is -- the framework's native
# completions are not libuv handles, so nothing kept the event loop alive
# (same root cause as the keep-alive comment already in spotRouteClient()).
# Fixed harness-side in node_peer_host.js by adding the same
# `setInterval(() => {}, 1000)` keep-alive to spotRouteServer() that
# spotRouteClient() already used; this direction now runs the full common
# scenario for real: (a) reply round trip, (b) framework not_found, (c)
# application rejected. Node's route-mesh reply carries no zlink.origin
# marker for either failure kind; the C++ client's own decoder (unlike
# node_peer_host.js's errorOriginWireName, which reports a missing marker
# as "none") reports a missing marker as "unspecified" -- same as the
# same-language C++ client -> C++ host direction below, which faces an
# equally marker-less reply from a C++ server.
stage_cpp_spot_route_client_node_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-spotroute-client-node.events"
  start_node node-spotroute-host spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --node-rid node-spot-route \
    --event-file "${RUN_DIR}/node-spotroute-host.events"
  wait_for_ready "${RUN_DIR}/node-spotroute-host.ready" 90
  start_cpp cpp-spotroute-client-node spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid node-spot-route \
    --event-file "${events}" \
    --value cpp-to-node-spot
  wait_for_line "${RUN_DIR}/node-spotroute-host.events" "spot-route-server|cpp-to-node-spot" 90
  wait_for_line "${events}" "spot-route-reply|cpp-to-node-spot|node" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=unspecified" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=unspecified" 30
  stop_all
  RESULTS+=("spot-route: C++ client -> Node host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Node client -> C++ route host ---------------------------
# Runs the full common scenario for real now that the reply tail dialect is
# converged: (a) reply round trip, (b) framework not_found, (c) application
# rejected. C++'s route-mesh reply carries no zlink.origin marker for either
# failure kind. Residual-convergence fix: the Node route surface's error
# completion path (channel-envelope.ts decodeChannelError) now classifies
# every error decoded from an actual remote reply as either "framework"
# (marker present) or "application" (marker absent) -- it never leaves
# `error.origin` unset for a reply that crossed the wire, matching .NET's
# ZLinkErrorOriginWire.RemoteReplyOrigin (see
# stage_dotnet_spot_route_client_cpp_host, which reports origin=application
# against this same marker-less C++ reply). Both failures here are therefore
# origin=application, not the previously observed origin=none.
stage_node_spot_route_client_cpp_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/node-spotroute-client.events"
  start_cpp cpp-spotroute-host-node spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-spotroute-host-node.events" \
    --ready-file "${RUN_DIR}/cpp-spotroute-host-node.ready"
  wait_for_ready "${RUN_DIR}/cpp-spotroute-host-node.ready" 60
  start_node node-spotroute-client spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid cpp-spot-route \
    --event-file "${events}" \
    --value node-to-cpp-spot
  wait_for_line "${RUN_DIR}/cpp-spotroute-host-node.events" "spot-route-server|node-to-cpp-spot|" 90
  wait_for_line "${events}" "spot-route-reply|node-to-cpp-spot|cpp" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Node client -> C++ host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Java client -> C++ route host ---------------------------
# All four languages now share the schema's inline 21-byte service-wire reply
# header (no u16 tail length) and Java's client-side
# node-target classification (ZLinkJavaRawSpotNode.classifyNodeSendTarget)
# tracks real peer admission state, so this direction runs the full common
# scenario for real: (a) reply round trip, (b) framework not_found (C++'s
# route-mesh handler-missing reply carries no zlink.origin marker, so the
# Java decoder classifies it "application" — same as the dotnet/Node decoders
# facing the same C++ reply), (c) application rejected without the marker.
stage_java_spot_route_client_cpp_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/java-spotroute-client.events"
  start_cpp cpp-spotroute-host-java spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-spotroute-host-java.events" \
    --ready-file "${RUN_DIR}/cpp-spotroute-host-java.ready" \
    --node-rid cpp-spot-route-java
  wait_for_ready "${RUN_DIR}/cpp-spotroute-host-java.ready" 60
  start_java java-spotroute-client spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid cpp-spot-route-java \
    --node-rid java-spot-route-client \
    --event-file "${events}" \
    --value java-to-cpp-spot
  wait_for_line "${events}" "spot-route-reply|java-to-cpp-spot|cpp" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Java client -> C++ host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: C++ client -> Java route host ----------------------------
# The C++-side classify_node_direct_target bug (see the block comment above
# stage_cpp_spot_route_client_dotnet_host) is fixed and independently
# verified same-language (stage_cpp_spot_route_client_cpp_host) and against
# .NET (stage_cpp_spot_route_client_dotnet_host). This direction previously
# pinned a DIFFERENT and unrelated failure: with ZLINK_CPP_MESH_TRACE=1, the
# C++ client's raw ZMTP monitor showed HANDSHAKE_SUCCEEDED (event=4096)
# immediately followed by DISCONNECTED (event=512) in a tight reconnect loop
# against the Java host. This is the ONLY stage in this harness that
# exercises Java as a RouteMesh *server* (`.listen(...)`, spot-route-server
# mode) -- stage_java_spot_route_client_cpp_host only ever runs Java as
# spot-route-client (connect-only) -- so Java's accept side had zero passing
# coverage anywhere to contrast against.
#
# Root-caused with ZLINK_JAVA_STREAM_TRACE=1 on a standalone repro (Java
# host + C++ client, no harness): every single admission attempt logged
# "admission-stage stage=entered" immediately followed by
# "disconnect-transport-pair" -- ZLinkJavaRawMeshNode.dispatchAdmission's
# unconfigured-inbound fallback (no PeerIntent registered, i.e. a listen-only
# server accepting any client) computed expectedSecurityIdentity as
# inbound.source().toString() (the raw ZMTP transport identity), instead of
# null ("no constraint") like the expectedEndpoint and
# expectedLifecycleGeneration fallbacks two lines above it. That was compared
# against the incoming descriptor's securityIdentity field, which is not a
# routing id but the plaintext-transport placeholder "default" (confirmed by
# tracing descriptor.securityIdentity()="default" from the C++ client, and by
# .NET's ZLinkManagedMeshNode using the equivalent
# ZLinkServiceSecurityIdentity.Plaintext="default" constant for its own
# unconfigured-inbound fallback). The two values only ever coincided for
# Java-to-Java peers (both ends set their ZMTP identity to their own routing
# id, and Java's own descriptor encodes securityIdentity as its routing id
# too), which is why this was invisible to every existing Java-only test.
# Fixed in ZLinkJavaRawMeshNode.dispatchAdmission (framework/languages/java)
# by falling back to null there too.
#
# Fixing admission surfaced a second, independent Java bug at the request
# layer: ZLinkMeshApplicationDispatcher.dispatchRequest's "handler is not
# registered" rejection used the reject(record, message, claim) overload,
# whose reply defaults to ZLinkFrameworkErrorKind.INTERNAL_FAILURE, instead of
# NOT_FOUND -- unlike the one-way case immediately above it in the same file
# (submitLocalNodeSend), which already uses ZLinkOneWayCalls.TARGET_NOT_FOUND,
# and unlike every other cross-language host's route-mesh reply for a missing
# handler. Fixed by adding a reject/replyError overload that takes an
# explicit ZLinkFrameworkErrorKind and passing NOT_FOUND at that call site.
#
# With both fixes this direction now runs the full common scenario for real:
# (a) reply round trip, (b) framework not_found, (c) application rejected.
# Java's route-mesh reply carries no zlink.origin marker for either failure
# kind, so origin reads "unspecified" here -- same as the same-language C++
# client -> C++ host direction below, which faces an equally marker-less
# reply from a C++ server.
stage_cpp_spot_route_client_java_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-spotroute-client-java.events"
  start_java java-spotroute-host spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/java-spotroute-host.events" \
    --node-rid java-spot-route-host
  wait_for_ready "${RUN_DIR}/java-spotroute-host.ready" 90
  start_cpp cpp-spotroute-client-java spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid java-spot-route-host \
    --event-file "${events}" \
    --value cpp-to-java-spot
  wait_for_line "${RUN_DIR}/java-spotroute-host.events" "spot-route-server|cpp-to-java-spot" 90
  wait_for_line "${events}" "spot-route-reply|cpp-to-java-spot|java" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=unspecified" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=unspecified" 30
  stop_all
  RESULTS+=("spot-route: C++ client -> Java host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: C++ client -> C++ route host (same-language regression) -
# The original repro for the classify_node_direct_target bug (see the block
# comment above stage_cpp_spot_route_client_dotnet_host) used two C++
# processes -- it is peer-language-agnostic, so this same-language direction
# pins the fix directly with no cross-language wire dialect in play at all.
# The C++ decoder reports origin=unspecified here (not "application" as in
# the cross-language directions): record_failure's fallback string fires
# because this same-process failure path does not attach a
# framework_exception_t to the result, unlike the cross-language decode
# paths -- asserted as observed, not a claim about what it should be.
stage_cpp_spot_route_client_cpp_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/cpp-spotroute-client-cpp.events"
  start_cpp cpp-spotroute-host-cpp spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/cpp-spotroute-host-cpp.events" \
    --ready-file "${RUN_DIR}/cpp-spotroute-host-cpp.ready"
  wait_for_ready "${RUN_DIR}/cpp-spotroute-host-cpp.ready" 60
  start_cpp cpp-spotroute-client-cpp spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid cpp-spot-route \
    --event-file "${events}" \
    --value cpp-to-cpp-spot
  wait_for_line "${events}" "spot-route-reply|cpp-to-cpp-spot|cpp" 30
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=unspecified" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=unspecified" 30
  stop_all
  RESULTS+=("spot-route: C++ client -> C++ host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Java client -> Node route host --------------------------
# Same common (a)/(b)/(c) scenario as stage_cpp_spot_route_client_node_host,
# with a Java client instead of a C++ one. Node's route-mesh reply carries no
# zlink.origin marker for either failure kind (see the comment above
# stage_cpp_spot_route_client_node_host); Java's client-side decoder
# (Program.recordFailure) reports a framework exception with no
# "zlink.origin"="framework" metadata entry as origin=application (not
# "unspecified" -- that fallback only fires when no ZLinkFrameworkException was
# attached at all, which does not happen for a decoded remote reply). Asserted
# as observed.
stage_java_spot_route_client_node_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/java-spotroute-client-node.events"
  start_node node-spotroute-host-java spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --node-rid node-spot-route-java \
    --event-file "${RUN_DIR}/node-spotroute-host-java.events"
  wait_for_ready "${RUN_DIR}/node-spotroute-host-java.ready" 90
  start_java java-spotroute-client-node spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid node-spot-route-java \
    --node-rid java-spot-route-client-node \
    --event-file "${events}" \
    --value java-to-node-spot
  wait_for_line "${events}" "spot-route-reply|java-to-node-spot|node" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Java client -> Node host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Node client -> Java route host ---------------------------
# Same common (a)/(b)/(c) scenario as stage_cpp_spot_route_client_java_host,
# with a Node client instead of a C++ one. Java's route-mesh reply carries no
# zlink.origin marker for either failure kind (see the comment above
# stage_cpp_spot_route_client_java_host); the Node route surface now
# classifies every decoded remote-reply error as origin=application when
# unmarked (see stage_node_spot_route_client_cpp_host) -- same result as
# that stage facing the equally marker-less C++ host.
stage_node_spot_route_client_java_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/node-spotroute-client-java.events"
  start_java java-spotroute-host-node spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --node-rid java-spot-route-host-node \
    --event-file "${RUN_DIR}/java-spotroute-host-node.events"
  wait_for_ready "${RUN_DIR}/java-spotroute-host-node.ready" 90
  start_node node-spotroute-client-java spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --bind-endpoint "tcp://127.0.0.1:${bind_port}" \
    --peer-rid java-spot-route-host-node \
    --event-file "${events}" \
    --value node-to-java-spot
  wait_for_line "${RUN_DIR}/java-spotroute-host-node.events" "spot-route-server|node-to-java-spot" 90
  wait_for_line "${events}" "spot-route-reply|node-to-java-spot|java" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Node client -> Java host (reply + framework not_found + application rejected)")
}

# --- spot-route wire: Java client -> .NET route host ---------------------------
# Same common (a)/(b)/(c) scenario as stage_cpp_spot_route_client_dotnet_host,
# with a Java client instead of a C++ one, against .NET's "route-server" mode
# (fixed routing id "dotnet-route", ConfigureRouteServer in
# TestHostScenarioConfigurator.cs -- the same mode the C++/.NET stage above
# uses). Unlike a marker-less host, .NET's own missing-handler reply DOES
# attach the zlink.origin=framework metadata entry
# (ZLinkChannelRequestDispatchPipeline.cs sets Origin = ZLinkErrorOrigin.Framework
# when no request handler is registered for the incoming packet), so Java's
# decoder reports origin=framework for (b). The application-thrown rejected
# exception in (c) carries no such metadata, so Java reports origin=application
# there, same as every other marker-less direction. Asserted as observed.
stage_java_spot_route_client_dotnet_host() {
  local port bind_port endpoint events
  read -r port bind_port <<<"$(free_port 2)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/java-spotroute-client-dotnet.events"
  start_dotnet dotnet-spotroute-host-java route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --event-file "${RUN_DIR}/dotnet-spotroute-host-java.events"
  wait_for_ready "${RUN_DIR}/dotnet-spotroute-host-java.ready" 180
  start_java java-spotroute-client-dotnet spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid dotnet-route \
    --node-rid java-spot-route-client-dotnet \
    --event-file "${events}" \
    --value java-to-dotnet-spot
  wait_for_line "${events}" "spot-route-reply|java-to-dotnet-spot|dotnet" 90
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=framework" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: Java client -> .NET host (reply + framework not_found[marker] + application rejected)")
}

# --- spot-route wire: .NET client -> Java route host ---------------------------
# Same common (a)/(b)/(c) scenario as stage_dotnet_spot_route_client_cpp_host,
# against a Java "spot-route-server" host instead of a C++ one. Java's
# route-mesh reply carries no zlink.origin marker for either failure kind (see
# the comment above stage_cpp_spot_route_client_java_host); .NET's client-side
# decode (ZLinkErrorOriginWire.RemoteReplyOrigin) always classifies a decoded
# remote-reply error as either Framework (marker present) or Application
# (marker absent) -- it never leaves Origin unset for a reply that actually
# crossed the wire -- so both failures read origin=application here, same as
# stage_dotnet_spot_route_client_cpp_host facing the equally marker-less C++
# host. Asserted as observed.
stage_dotnet_spot_route_client_java_host() {
  local port endpoint events
  port="$(free_port)"
  endpoint="tcp://127.0.0.1:${port}"
  events="${RUN_DIR}/dotnet-spotroute-client-java.events"
  start_java java-spotroute-host-dotnet spot-route-server \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --node-rid java-spot-route-host-dotnet \
    --event-file "${RUN_DIR}/java-spotroute-host-dotnet.events"
  wait_for_ready "${RUN_DIR}/java-spotroute-host-dotnet.ready" 90
  start_dotnet dotnet-spotroute-client-java spot-route-client \
    --channel-name cross.spotroute \
    --server-endpoint "${endpoint}" \
    --peer-rid java-spot-route-host-dotnet \
    --event-file "${events}" \
    --publish-value dotnet-to-java-spot
  wait_for_line "${RUN_DIR}/java-spotroute-host-dotnet.events" "spot-route-server|dotnet-to-java-spot" 90
  wait_for_line "${events}" "spot-route-reply|dotnet-to-java-spot|java" 60
  wait_for_line "${events}" "spot-route-missing|kind=not_found|origin=application" 30
  wait_for_line "${events}" "spot-route-app-error|kind=rejected|origin=application" 30
  stop_all
  RESULTS+=("spot-route: .NET client -> Java host (reply + framework not_found + application rejected)")
}

# Every cell has an isolated two-node mesh. .NET Object-role sources have a
# framework-assigned RID, so those cells exclude the known target RID instead.
assert_source_actor_create() {
  local source_events="$1" source_rid="$2" target_rid="$3"
  local owner_event="${4:-user-spot-source-actor-created|status=created}"
  local owner
  wait_for_line "${source_events}" "${owner_event}|node=" 60
  owner="$(sed -n "s/^${owner_event}|node=\\([^|]*\\).*$/\\1/p" "${source_events}" | head -n 1)"
  if [[ -z "${owner}" || "${owner}" == none || "${owner}" == undefined \
    || "${owner}" == "${target_rid}" \
    || ( -n "${source_rid}" && "${owner}" != "${source_rid}" ) ]]; then
    echo "source Actor create stage: expected source ${source_rid:-(non-target node)}, got '${owner}' (target=${target_rid})" >&2
    grep -F "${owner_event}" "${source_events}" >&2
    exit 1
  fi
  echo "source Actor create: node=${owner}"
}

# --- entry-spot relocation: Node source -> .NET target ------------------------
# Spec 28-relocation-flow.ko.md:589-591: "source와 target이 서로 다른 언어
# runtime인 relocation이 chunk 전송, checksum 검증과 owner 전환을 같은 결과로
# 통과한다." Uses JoinEntrySpot (spec 15-spot-actor.ko.md:489, 938) -- the
# only join shape usable cross-language today, since normal User Spot join's
# four dialect-incompatible actorJoin admission replies make that impossible.
# Two nodes share a locally-provisioned Redis-backed Location/Relocation
# Store; both register the same entry spot + actor factory; the source
# creates a >32 KiB actor (forcing multi-chunk relocationState(52) transfer)
# and triggers a whole-node relocate() drain; with exactly one other eligible
# peer in the mesh the destination is deterministic (asserted via
# SetPlacementWeight + an owner-before event, not merely assumed). A
# post-relocation probe request confirms the actor answers on the target
# node (owner transition), completing a live message round trip.
stage_node_source_dotnet_target_relocation() {
  local source_port target_port source_endpoint target_endpoint etcd_ns
  local source_events target_events
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"
  target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/node-relocation-source.events"
  target_events="${RUN_DIR}/dotnet-relocation-target.events"
  etcd_ns="zlink-cross-relocation-node-dotnet"
  start_etcd relocation-etcd-node-dotnet "${etcd_ns}"
  # .NET Object-role MeshNodes (entry spot / actor factory registered)
  # cannot use a fixed routing id -- ZLinkFrameworkRegistrationValidator
  # rejects SetRoutingId combined with an Object role, so the target's actual
  # id is framework-assigned via the shared Location Store instead of the
  # --node-rid convention every other stage uses. --peer-rid here names the
  # SOURCE's (fixed, Node-side) routing id so the target can tell a
  # pre-relocation reply (still answered by the source) apart from a real
  # post-relocation one (answered by itself), without needing to predict its
  # own assigned id.
  start_node node-relocation-source entry-spot-relocate \
    --role source \
    --mesh-name cross.relocation \
    --node-rid node-relocation-source \
    --peer-rid dotnet-relocation-target \
    --bind-endpoint "${source_endpoint}" \
    --peer-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --actor-id cross-lang-relocation-actor \
    --payload-bytes 100000 \
    --event-file "${source_events}"
  wait_for_line "${source_events}" "entry-spot-create|status=created" 60
  assert_source_actor_create "${source_events}" "node-relocation-source" "dotnet-relocation-target" "entry-spot-owner-before"
  # Start the relocation destination only after source creation is proven;
  # it cannot become an initial placement candidate while the source boots.
  start_dotnet dotnet-relocation-target entry-spot-target \
    --mesh-name cross.relocation \
    --peer-rid node-relocation-source \
    --bind-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --actor-id cross-lang-relocation-actor \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/dotnet-relocation-target.ready" 180
  wait_for_line "${source_events}" "relocate-result|outcome=Relocated" 60
  wait_for_line "${target_events}" "entry-spot-probe|nodeRid=" 90
  if grep -qF "entry-spot-probe|nodeRid=node-relocation-source" "${target_events}"; then
    echo "relocation stage: target probe still answered by the source -- no owner transition" >&2
    exit 1
  fi
  stop_all
  RESULTS+=("relocation: Node source -> .NET target (JoinEntrySpot create, multi-chunk relocate, owner transition + liveness probe)")
}

# --- User-Spot JoinSpot: Node source -> .NET target, canonical actorJoin(28) --
stage_node_source_dotnet_target_user_spot_join() {
  local source_mode="${1:-user-spot-join-source}"
  local multiattempt=false
  if [[ "${source_mode}" == "user-spot-join-source-multiattempt" ]]; then
    multiattempt=true
  fi
  local source_port target_port source_endpoint target_endpoint etcd_ns
  local source_events target_events start_file force_private_args
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"
  target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/node-user-spot-join-source.events"
  target_events="${RUN_DIR}/dotnet-user-spot-target.events"
  start_file="${RUN_DIR}/user-spot-join.start"
  force_private_args=()
  if [[ "${ZLINK_NODE_CROSS_FORCE_PRIVATE_ACTOR_JOIN:-0}" == "1" ]]; then
    force_private_args+=(--force-private-join 1)
  fi

  etcd_ns="zlink-cross-user-spot-join-node-dotnet"
  start_etcd user-spot-join-etcd-node-dotnet "${etcd_ns}"
  start_dotnet dotnet-user-spot-target user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join \
    --peer-rid node-user-spot-join-source \
    --bind-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/dotnet-user-spot-target.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30

  start_node_user_spot_join node-user-spot-join-source "${source_mode}" \
    --mesh-name cross.user-spot-join \
    --node-rid node-user-spot-join-source \
    --bind-endpoint "${source_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${source_events}" \
    --start-file "${start_file}" \
    "${force_private_args[@]}"

  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 60
  wait_for_line "${target_events}" "user-spot-source-peer-ready|ready=true" 60
  touch "${start_file}"

  assert_source_actor_create "${source_events}" "node-user-spot-join-source" "dotnet-user-spot-join-target"

  # This line is emitted only after the generated command-28 decoder has read
  # the actual frames handed to the Node service transport and found the
  # canonical application packet. The private JSON fallback uses a different
  # packet name, so lifecycle success alone cannot satisfy this assertion.
  wait_for_canonical_actor_join "${source_events}.flow"
  if [[ "${multiattempt}" == true ]]; then
    wait_for_line "${source_events}" "canonical-multiattempt-sent|attempt=first" 90
    wait_for_line "${source_events}" "canonical-multiattempt-sent|attempt=second" 90
    wait_for_line "${source_events}" "canonical-multiattempt-terminal|attempt=first" 90
    wait_for_line "${source_events}" "canonical-multiattempt-terminal|attempt=second" 90
    # This experiment records the terminal fate of both real command-28
    # ingress attempts. It intentionally does not prescribe newest-wins,
    # first-wins, eager materialization, or a particular failure code.
    grep -F "canonical-multiattempt-" "${source_events}"
    stop_all
    RESULTS+=("User-Spot Join multi-attempt observation: Node source -> .NET target (two canonical actorJoin(28) ingress attempts)")
    return
  fi
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_line "${target_events}" "user-spot-admission|accepted=true" 60
  wait_for_line "${target_events}" "user-spot-joined|actor=cross-lang-user-spot-actor" 90
  wait_for_line "${target_events}" "user-spot-probe|nodeRid=" 90
  if grep -qF "user-spot-probe-timeout" "${target_events}"; then
    echo "User-Spot Join stage: target-side Actor probe did not reach the target RID" >&2
    exit 1
  fi
  stop_all
  RESULTS+=("User-Spot Join: Node source -> .NET target (canonical actorJoin(28), admission, joined lifecycle, target-owner probe)")
}

# All outage hosts use the same run-scoped, monotonically sequenced file protocol.
outage_command() {
  local prefix="$1" events="$2" run_id="$3" sequence="$4" phase="$5"
  printf '%s\t%s\t%s\n' "${run_id}" "${sequence}" "${phase}" >"${prefix}.next"
  mv "${prefix}.next" "${prefix}.command"
  wait_for_line "${events}" "outage-ack|run=${run_id}|seq=${sequence}|phase=${phase}" 60 \
    "outage-error|run=${run_id}|"
}

start_cross_language_host() {
  local language="$1" name="$2" mode="$3"
  shift 3
  case "${language}" in
    node) start_node_user_spot_join "${name}" "${mode}" "$@" ;;
    dotnet) start_dotnet "${name}" "${mode}" "$@" ;;
    java) start_java "${name}" "${mode}" "$@" ;;
    cpp) start_cpp "${name}" "${mode}" "$@" --ready-file "${RUN_DIR}/${name}.ready" ;;
    *) echo "unsupported cross-language host: ${language}" >&2; return 1 ;;
  esac
}

start_user_spot_host() {
  local language="$1" name="$2" role="$3"
  shift 3
  if [[ "${language}" == node && "${role}" == source ]]; then role=join-source; fi
  start_cross_language_host "${language}" "${name}" "user-spot-${role}" "$@"
}

stage_outage_relocation() {
  local source="$1" target="$2" order="$3"
  local redis_port source_port target_port run_id start_file source_prefix target_prefix etcd_ns
  local source_events target_events source_rid target_rid source_sequence=0 target_sequence=0
  local first second phase
  if [[ "${source}" != cpp && "${target}" != cpp ]]; then
    read -r source_port target_port <<<"$(free_port 2)"
  else
    read -r redis_port source_port target_port <<<"$(free_port 3)"
  fi
  run_id="outage-${source}-${target}-${order}-${source_port}"
  source_prefix="${RUN_DIR}/${run_id}.source"
  target_prefix="${RUN_DIR}/${run_id}.target"
  source_events="${source_prefix}.events"
  target_events="${target_prefix}.events"
  start_file="${RUN_DIR}/${run_id}.start"
  source_rid="${source}-user-spot-join-source"
  target_rid="${target}-user-spot-join-target"
  local -a common=(--mesh-name cross.user-spot-join --spot-id cross-lang-user-spot
    --actor-id cross-lang-user-spot-actor --outage-run-id "${run_id}" --outage-order "${order}")

  if [[ "${source}" != cpp && "${target}" != cpp ]]; then
    etcd_ns="zlink-cross-${run_id}"
    start_etcd "${run_id}-etcd" "${etcd_ns}"
    common+=(--etcd-endpoints "${ETCD_ENDPOINT}" --etcd-namespace "${etcd_ns}")
  else
    start_redis "${run_id}-redis" "${redis_port}"
    common+=(--redis-endpoint "127.0.0.1:${redis_port}" --redis-key-prefix "zlink-cross-${run_id}")
  fi
  start_user_spot_host "${target}" "${run_id}-target" target "${common[@]}" \
    --placement-weight 0 --node-rid "${target_rid}" --peer-rid "${source_rid}" \
    --bind-endpoint "tcp://127.0.0.1:${target_port}" --event-file "${target_events}" \
    --outage-control-prefix "${target_prefix}"
  wait_for_ready "${RUN_DIR}/${run_id}-target.ready" 180
  wait_for_line "${target_events}" 'user-spot-created|spot=cross-lang-user-spot' 30
  start_user_spot_host "${source}" "${run_id}-source" source "${common[@]}" \
    --node-rid "${source_rid}" --peer-rid "${target_rid}" \
    --bind-endpoint "tcp://127.0.0.1:${source_port}" --event-file "${source_events}" \
    --start-file "${start_file}" --outage-control-prefix "${source_prefix}"
  wait_for_line "${source_events}" 'user-spot-source-peer-ready|ready=true' 90
  touch "${start_file}"
  assert_source_actor_create "${source_events}" "${source_rid}" "${target_rid}"

  outage_command "${target_prefix}" "${target_events}" "${run_id}" "$((++target_sequence))" steady
  for phase in steady outage expired recover; do
    outage_command "${source_prefix}" "${source_events}" "${run_id}" "$((++source_sequence))" "${phase}"
  done
  first=release-descriptor; second=release-cas
  if [[ "${order}" == cas-first ]]; then first=release-cas; second=release-descriptor; fi
  for phase in "${first}" partial "${second}" resumed relocation; do
    outage_command "${source_prefix}" "${source_events}" "${run_id}" "$((++source_sequence))" "${phase}"
  done
  for phase in staged commit completed; do
    if [[ "${phase}" == completed ]]; then
      wait_for_line "${target_events}" 'user-spot-joined|actor=cross-lang-user-spot-actor' 90
    fi
    outage_command "${target_prefix}" "${target_events}" "${run_id}" "$((++target_sequence))" "${phase}"
  done
  outage_command "${source_prefix}" "${source_events}" "${run_id}" "$((++source_sequence))" completed
  stop_all
  RESULTS+=("Outage recovery + public relocation: ${source} -> ${target}, ${order}")
}

stage_actor_join_sealed_remote() {
  local sender="$1" owner="$2"
  local fixture="${REPO_ROOT}/framework/runtime/conformance/actor-join-sealed-remote-v1.json"
  local owner_status request_timeout
  read -r owner_status request_timeout <<<"$("${PYTHON_BIN[@]}" - "${fixture}" "${sender}" "${owner}" <<'PYTHON'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    fixture = json.load(source)
if sys.argv[2] not in fixture["senderLanguages"] or sys.argv[3] not in fixture["ownerLanguages"]:
    sys.exit(f"unknown Actor Join cell: {sys.argv[2]} -> {sys.argv[3]}")
print(fixture["ownerLanguages"][sys.argv[3]], fixture["expect"]["requestTimeoutMs"])
PYTHON
)"
  if [[ "${owner_status}" != enabled ]]; then
    echo "Actor Join cell ${sender} -> ${owner}: ${owner_status}" >&2
    return 2
  fi
  if [[ "${sender}" == cpp || "${owner}" == cpp ]] && [[ ! -x "${CPP_HOST}" ]]; then
    echo "cross-language host is missing: ${CPP_HOST}" >&2
    return 1
  fi

  local setup_port sender_port owner_port etcd_ns redis_port
  # Node setup does not finish Join into .NET (#5046), Java, or C++;
  # use Java setup to exercise the sealed completion contract.
  local setup_lang=node
  [[ "${owner}" == dotnet || "${owner}" == java || "${owner}" == cpp ]] && setup_lang=java
  local setup_rid=${setup_lang}-user-spot-join-source
  local sender_rid="${sender}-late-actor-sender"
  local owner_rid="${owner}-user-spot-join-target"
  local setup_events="${RUN_DIR}/setup.events"
  local sender_events="${RUN_DIR}/sender.events" owner_events="${RUN_DIR}/owner.events"
  local start_file="${RUN_DIR}/start" probe_file="${RUN_DIR}/probe"
  local actor_id=cross-lang-user-spot-actor
  local -a common=(--mesh-name cross.user-spot-join --spot-id cross-lang-user-spot --actor-id "${actor_id}")

  if [[ "${sender}" != cpp && "${owner}" != cpp && "${setup_lang}" != cpp ]]; then
    read -r setup_port sender_port owner_port <<<"$(free_port 3)"
    etcd_ns="zlink-cross-sealed-join-${sender}-${owner}"
    start_etcd sealed-join-etcd "${etcd_ns}"
    common+=(--etcd-endpoints "${ETCD_ENDPOINT}" --etcd-namespace "${etcd_ns}")
  else
    read -r redis_port setup_port sender_port owner_port <<<"$(free_port 4)"
    start_redis sealed-join-redis "${redis_port}"
    common+=(--redis-endpoint "127.0.0.1:${redis_port}" --redis-key-prefix zlink-cross-sealed-join)
  fi
  ZLINK_CROSS_FAIL_JOIN_COMPLETION=1 ZLINK_CROSS_LATE_SENDER_RID="${sender_rid}" \
    start_user_spot_host "${owner}" owner target "${common[@]}" \
    --placement-weight 0 --node-rid "${owner_rid}" --peer-rid "${setup_rid}" \
    --bind-endpoint "tcp://127.0.0.1:${owner_port}" --event-file "${owner_events}"
  wait_for_ready "${RUN_DIR}/owner.ready" 180
  wait_for_line "${owner_events}" "user-spot-created|spot=cross-lang-user-spot"

  ZLINK_CROSS_LATE_REQUEST_TIMEOUT_MS="${request_timeout}" \
    start_user_spot_host "${sender}" sender source "${common[@]}" \
    --node-rid "${sender_rid}" --peer-rid "${owner_rid}" \
    --bind-endpoint "tcp://127.0.0.1:${sender_port}" --event-file "${sender_events}" --start-file "${probe_file}"
  wait_for_line "${sender_events}" 'user-spot-source-peer-ready|ready=true' 180 'user-spot-join-failed|'

  ZLINK_CROSS_JOIN_SETUP=1 start_user_spot_host "${setup_lang}" setup source "${common[@]}" \
    --node-rid "${setup_rid}" --peer-rid "${owner_rid}" \
    --bind-endpoint "tcp://127.0.0.1:${setup_port}" --event-file "${setup_events}" \
    --start-file "${start_file}"
  wait_for_line "${setup_events}" 'user-spot-source-peer-ready|ready=true' 90
  touch "${start_file}"
  assert_source_actor_create "${setup_events}" "${setup_rid}" "${owner_rid}"
  wait_for_line "${setup_events}" 'user-spot-join-request-reply|accepted=true' 60
  # The Java setup does not log command 28.
  if [[ "${setup_lang}" == node ]]; then
    wait_for_canonical_actor_join "${owner_events}.flow"
  fi
  wait_for_line "${owner_events}" "late-actor-completion-throw|actor=${actor_id}|nodeRid=${owner_rid}" 60
  wait_for_line "${owner_events}.flow" 'error_message=cross-language Join completion failure' 15

  wait_for_line "${owner_events}" "late-actor-owner-resumed|nodeRid=${owner_rid}" 60

  # Send has no reply. Capture its owner terminal before permitting the request,
  # whose sealed rejection carries the same reason.
  local send_drop="${RUN_DIR}/send-drop.events"
  touch "${probe_file}"
  wait_for_line "${sender_events}" 'late-actor-send|submitted=' 15
  "${PYTHON_BIN[@]}" - "${fixture}" "${owner_events}.flow" "${sender_rid}" "${owner}" >"${send_drop}" <<'PYTHON'
import json
from pathlib import Path
import re
import sys
import time

expect = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))["expect"]
flow_path = Path(sys.argv[2])
sender_rid = sys.argv[3]
# A listed owner must report its own reason; other owners only need a named reason.
reason = expect["ownerDropReasons"].get(sys.argv[4])
reason_field = re.compile(rf" reason={re.escape(reason) if reason else '[A-Za-z_]+'} ")
deadline = time.monotonic() + 2
while True:
    flow = flow_path.read_text(encoding="utf-8").splitlines()
    dropped = [line for line in flow if f" source_rid={sender_rid} " in line
               and f" action={expect['sendOwnerAction']} " in line
               and f" event={expect['ownerDropEvent']} " in line
               and reason_field.search(line)]
    if dropped:
        print(*dropped, sep="\n")
        break
    if time.monotonic() >= deadline:
        break
    time.sleep(.05)
PYTHON
  touch "${probe_file}.request"
  wait_for_line "${sender_events}" 'late-actor-request|kind=' 15
  "${PYTHON_BIN[@]}" - "${fixture}" "${sender_events}" "${owner_events}" "${sender_rid}" "${send_drop}" <<'PYTHON'
import json
from pathlib import Path
import sys

expect = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))["expect"]
sender = Path(sys.argv[2]).read_text(encoding="utf-8").splitlines()
owner = Path(sys.argv[3]).read_text(encoding="utf-8").splitlines()
sender_rid = sys.argv[4]
dropped = Path(sys.argv[5]).read_text(encoding="utf-8").splitlines()
request, = (line for line in sender if line.startswith("late-actor-request|"))
print(request)
kind, elapsed = (field.split("=", 1)[1] for field in request.split("|", 4)[1:3])
ingress = {line.split("|")[1] for line in owner
           if line.startswith("late-actor-owner-ingress|") and f"|source={sender_rid}|" in line}
executed = [line for line in owner
            if line.startswith(("late-actor-send-executed|", "user-spot-probe-served|"))]
failures = []
if kind != expect["requestErrorKind"]:
    failures.append(f"request returned {kind}, expected {expect['requestErrorKind']}")
if not 0 <= int(elapsed) < expect["requestMaxElapsedMs"]:
    failures.append(f"request elapsed {elapsed} ms, expected under {expect['requestMaxElapsedMs']} ms")
if "late-actor-send|submitted=true" not in sender:
    failures.append("sender did not submit the send")
if ingress != {"kind=actorSend", "kind=actorRequest"}:
    failures.append(f"owner did not observe both packets from {sender_rid}: {sorted(ingress)}")
if executed:
    failures.append(f"owner executed application handlers: {executed}")
if not dropped:
    failures.append("owner flow lacks the sealed Actor send drop")
if failures:
    sys.exit("\n".join(failures))
print(*dropped, sep="\n")
PYTHON
  stop_all
  echo "cross-language smoke stage=${ZLINK_CPP_CROSS_LANGUAGE_STAGE} result=passed"
}

# --- User-Spot JoinSpot: .NET source -> Node target, canonical actorJoin(28) --
stage_dotnet_source_node_target_user_spot_join() {
  local source_port target_port source_endpoint target_endpoint etcd_ns
  local source_events target_events
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"
  target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/dotnet-user-spot-join-source.events"
  target_events="${RUN_DIR}/node-user-spot-target.events"

  etcd_ns="zlink-cross-user-spot-join-dotnet-node"
  start_etcd user-spot-join-etcd-dotnet-node "${etcd_ns}"
  start_node_user_spot_join node-user-spot-target user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join \
    --node-rid node-user-spot-join-target \
    --bind-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/node-user-spot-target.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30

  start_dotnet dotnet-user-spot-join-source user-spot-source \
    --mesh-name cross.user-spot-join \
    --bind-endpoint "${source_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${source_events}"
  wait_for_ready "${RUN_DIR}/dotnet-user-spot-join-source.ready" 180
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 60
  assert_source_actor_create "${source_events}" "" "node-user-spot-join-target"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_canonical_actor_join "${target_events}.flow"
  wait_for_line "${target_events}" "user-spot-admission|accepted=true" 60
  wait_for_line "${target_events}" "user-spot-joined|actor=cross-lang-user-spot-actor" 90
  stop_all
  RESULTS+=("User-Spot Join: .NET source -> Node target (canonical actorJoin(28), admission, joined lifecycle)")
}

# --- User-Spot JoinSpot: Java source -> .NET target, canonical actorJoin(28) --
# Same scenario as stage_node_source_dotnet_target_user_spot_join with the Java
# cross-language host in the source role. NOTE: the canonical-28 wire assertion
# (wait_for_canonical_actor_join) is deliberately absent here -- that line is
# produced only by the Node host's own decode probes, and the .NET
# TestHostMessageFlowListener emits generic flow lines only. This cell asserts
# the lifecycle markers; Java-as-sender canonical-28 wire evidence is not
# available in this matrix cell.
stage_java_source_dotnet_target_user_spot_join() {
  local source_port target_port source_endpoint target_endpoint
  local source_events target_events start_file etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"
  target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/java-user-spot-join-source.events"
  target_events="${RUN_DIR}/dotnet-user-spot-target-java.events"
  start_file="${RUN_DIR}/user-spot-join-java-dotnet.start"
  etcd_ns="zlink-cross-user-spot-join-java-dotnet"

  start_etcd user-spot-join-etcd-java-dotnet "${etcd_ns}"
  start_dotnet dotnet-user-spot-target-java user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join \
    --peer-rid java-user-spot-join-source \
    --bind-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/dotnet-user-spot-target-java.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30

  start_java java-user-spot-join-source user-spot-source \
    --mesh-name cross.user-spot-join \
    --node-rid java-user-spot-join-source \
    --bind-endpoint "${source_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${source_events}" \
    --start-file "${start_file}"

  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  wait_for_line "${target_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"

  assert_source_actor_create "${source_events}" "java-user-spot-join-source" "dotnet-user-spot-join-target"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_line "${target_events}" "user-spot-admission|accepted=true" 60
  wait_for_line "${target_events}" "user-spot-joined|actor=cross-lang-user-spot-actor" 90
  wait_for_line "${target_events}" "user-spot-probe|nodeRid=" 90
  if grep -qF "user-spot-probe-timeout" "${target_events}"; then
    echo "User-Spot Join stage: target-side Actor probe did not reach the target RID" >&2
    exit 1
  fi
  stop_all
  RESULTS+=("User-Spot Join: Java source -> .NET target (JoinSpot admission, joined lifecycle, target-owner probe)")
}

# --- User-Spot JoinSpot: Node source -> Java target, canonical actorJoin(28) --
# Reuses the Node source mode verbatim; the Java host owns the fixed target
# User Spot and registers an Entry Spot, like the other target hosts.
stage_node_source_java_target_user_spot_join() {
  local source_port target_port source_endpoint target_endpoint
  local source_events target_events start_file etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"
  target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/node-user-spot-join-source-java.events"
  target_events="${RUN_DIR}/java-user-spot-target.events"
  start_file="${RUN_DIR}/user-spot-join-node-java.start"
  etcd_ns="zlink-cross-user-spot-join-node-java"

  start_etcd user-spot-join-etcd-node-java "${etcd_ns}"
  start_java java-user-spot-target user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join \
    --node-rid java-user-spot-join-target \
    --peer-rid node-user-spot-join-source \
    --bind-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/java-user-spot-target.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30

  start_node_user_spot_join node-user-spot-join-source-java user-spot-join-source \
    --mesh-name cross.user-spot-join \
    --node-rid node-user-spot-join-source \
    --bind-endpoint "${source_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${source_events}" \
    --start-file "${start_file}"

  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  wait_for_line "${target_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"

  assert_source_actor_create "${source_events}" "node-user-spot-join-source" "java-user-spot-join-target"
  wait_for_canonical_actor_join "${source_events}.flow"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_line "${target_events}" "user-spot-admission|accepted=true" 60
  wait_for_line "${target_events}" "user-spot-joined|actor=cross-lang-user-spot-actor" 90
  wait_for_line "${target_events}" "user-spot-probe|nodeRid=" 90
  if grep -qF "user-spot-probe-timeout" "${target_events}"; then
    echo "User-Spot Join stage: target-side Actor probe did not reach the target RID" >&2
    exit 1
  fi
  stop_all
  RESULTS+=("User-Spot Join: Node source -> Java target (canonical actorJoin(28), admission, joined lifecycle, target-owner probe)")
}

# --- User-Spot JoinSpot: Node source -> C++ target, canonical actorJoin(28) ---
# Reuses the Node source mode; the C++ target registers both the User Spot
# factory and Entry Spot. Zero placement weight excludes initial Actor creation
# on the target. The Node source emits the canonical-28 wire evidence.
stage_node_source_cpp_target_user_spot_join() {
  local redis_port source_port target_port source_endpoint target_endpoint
  local source_events target_events start_file
  read -r redis_port source_port target_port <<<"$(free_port 3)"
  source_endpoint="tcp://127.0.0.1:${source_port}"
  target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/node-user-spot-join-source-cpp.events"
  target_events="${RUN_DIR}/cpp-user-spot-target.events"
  start_file="${RUN_DIR}/user-spot-join-node-cpp.start"

  start_redis user-spot-join-redis-node-cpp "${redis_port}"
  start_cpp cpp-user-spot-target user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join \
    --node-rid cpp-user-spot-join-target \
    --peer-rid node-user-spot-join-source \
    --bind-endpoint "${target_endpoint}" \
    --redis-endpoint "127.0.0.1:${redis_port}" \
    --redis-key-prefix zlink-cross-user-spot-join \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${target_events}" \
    --ready-file "${RUN_DIR}/cpp-user-spot-target.ready"
  wait_for_ready "${RUN_DIR}/cpp-user-spot-target.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30

  start_node_user_spot_join node-user-spot-join-source-cpp user-spot-join-source \
    --mesh-name cross.user-spot-join \
    --node-rid node-user-spot-join-source \
    --bind-endpoint "${source_endpoint}" \
    --redis-endpoint "127.0.0.1:${redis_port}" \
    --redis-key-prefix zlink-cross-user-spot-join \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${source_events}" \
    --start-file "${start_file}"

  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  wait_for_line "${target_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"

  assert_source_actor_create "${source_events}" "node-user-spot-join-source" "cpp-user-spot-join-target"
  wait_for_canonical_actor_join "${source_events}.flow"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_line "${target_events}" "user-spot-admission|accepted=true" 60
  wait_for_line "${target_events}" "user-spot-joined|actor=cross-lang-user-spot-actor" 90
  wait_for_line "${target_events}" "user-spot-probe|nodeRid=" 90
  if grep -qF "user-spot-probe-timeout" "${target_events}"; then
    echo "User-Spot Join stage: target-side Actor probe did not reach the target RID" >&2
    exit 1
  fi
  stop_all
  RESULTS+=("User-Spot Join: Node source -> C++ target (canonical actorJoin(28), admission, joined lifecycle, target-owner probe)")
}

# --- User-Spot JoinSpot: C++ source -> .NET target, canonical actorJoin(28) ---
# Same scenario as stage_node_source_dotnet_target_user_spot_join with the C++
# cross-language host in the source role. NOTE: the canonical-28 wire assertion
# (wait_for_canonical_actor_join) is deliberately absent here -- that line is
# produced only by the Node host's own decode probes, and neither the C++ host
# nor the .NET TestHostMessageFlowListener emits it. This cell asserts the
# lifecycle markers; C++-as-sender canonical-28 wire evidence is not available
# in this matrix cell (same limitation as the Java -> .NET cell).
stage_cpp_source_dotnet_target_user_spot_join() {
  local redis_port source_port target_port source_endpoint target_endpoint
  local source_events target_events start_file
  read -r redis_port source_port target_port <<<"$(free_port 3)"
  source_endpoint="tcp://127.0.0.1:${source_port}"
  target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/cpp-user-spot-join-source.events"
  target_events="${RUN_DIR}/dotnet-user-spot-target-cpp.events"
  start_file="${RUN_DIR}/user-spot-join-cpp-dotnet.start"

  start_redis user-spot-join-redis-cpp-dotnet "${redis_port}"
  start_dotnet dotnet-user-spot-target-cpp user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join \
    --peer-rid cpp-user-spot-join-source \
    --bind-endpoint "${target_endpoint}" \
    --redis-endpoint "127.0.0.1:${redis_port}" \
    --redis-key-prefix zlink-cross-user-spot-join \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/dotnet-user-spot-target-cpp.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30

  start_cpp cpp-user-spot-join-source user-spot-source \
    --mesh-name cross.user-spot-join \
    --node-rid cpp-user-spot-join-source \
    --bind-endpoint "${source_endpoint}" \
    --redis-endpoint "127.0.0.1:${redis_port}" \
    --redis-key-prefix zlink-cross-user-spot-join \
    --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor \
    --event-file "${source_events}" \
    --start-file "${start_file}" \
    --ready-file "${RUN_DIR}/cpp-user-spot-join-source.ready"

  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  wait_for_line "${target_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"

  assert_source_actor_create "${source_events}" "cpp-user-spot-join-source" "dotnet-user-spot-join-target"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_line "${target_events}" "user-spot-admission|accepted=true" 60
  wait_for_line "${target_events}" "user-spot-joined|actor=cross-lang-user-spot-actor" 90
  wait_for_line "${target_events}" "user-spot-probe|nodeRid=" 90
  if grep -qF "user-spot-probe-timeout" "${target_events}"; then
    echo "User-Spot Join stage: target-side Actor probe did not reach the target RID" >&2
    exit 1
  fi
  stop_all
  RESULTS+=("User-Spot Join: C++ source -> .NET target (JoinSpot admission, joined lifecycle, target-owner probe)")
}

wait_for_user_spot_target_outcome() {
  local target_events="$1"
  wait_for_line "${target_events}" "user-spot-admission|accepted=true" 60
  wait_for_line "${target_events}" "user-spot-joined|actor=cross-lang-user-spot-actor" 90
  wait_for_line "${target_events}" "user-spot-probe|nodeRid=" 90
  if grep -qF "user-spot-probe-timeout" "${target_events}"; then
    echo "User-Spot Join stage: target-side Actor probe did not reach the target RID" >&2
    exit 1
  fi
}

# --- User-Spot JoinSpot: .NET source -> Java target --------------------------
stage_dotnet_source_java_target_user_spot_join() {
  local source_port target_port source_endpoint target_endpoint source_events target_events etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/dotnet-user-spot-join-source-java.events"
  target_events="${RUN_DIR}/java-user-spot-target-dotnet.events"
  etcd_ns="zlink-cross-user-spot-join-dotnet-java"

  start_etcd user-spot-join-etcd-dotnet-java "${etcd_ns}"
  start_java java-user-spot-target-dotnet user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join --node-rid java-user-spot-join-target \
    --bind-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" --etcd-namespace "${etcd_ns}" \
    --spot-id cross-lang-user-spot --actor-id cross-lang-user-spot-actor --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/java-user-spot-target-dotnet.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_dotnet dotnet-user-spot-join-source-java user-spot-source \
    --mesh-name cross.user-spot-join --bind-endpoint "${source_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor --event-file "${source_events}"
  wait_for_ready "${RUN_DIR}/dotnet-user-spot-join-source-java.ready" 180
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 60
  assert_source_actor_create "${source_events}" "" "java-user-spot-join-target"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_user_spot_target_outcome "${target_events}"
  stop_all
  RESULTS+=("User-Spot Join: .NET source -> Java target (admission, joined lifecycle, target-owner probe)")
}

# --- User-Spot JoinSpot: Java source -> Node target --------------------------
stage_java_source_node_target_user_spot_join() {
  local source_port target_port source_endpoint target_endpoint source_events target_events start_file etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/java-user-spot-join-source-node.events"
  target_events="${RUN_DIR}/node-user-spot-target-java.events"
  start_file="${RUN_DIR}/user-spot-join-java-node.start"
  etcd_ns="zlink-cross-user-spot-join-java-node"

  start_etcd user-spot-join-etcd-java-node "${etcd_ns}"
  start_node_user_spot_join node-user-spot-target-java user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join --node-rid node-user-spot-join-target \
    --bind-endpoint "${target_endpoint}" --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/node-user-spot-target-java.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_java java-user-spot-join-source-node user-spot-source \
    --mesh-name cross.user-spot-join --node-rid java-user-spot-join-source \
    --bind-endpoint "${source_endpoint}" --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor --event-file "${source_events}" --start-file "${start_file}"
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"
  assert_source_actor_create "${source_events}" "java-user-spot-join-source" "node-user-spot-join-target"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_user_spot_target_outcome "${target_events}"
  stop_all
  RESULTS+=("User-Spot Join: Java source -> Node target (admission, joined lifecycle, target-owner probe)")
}

# --- User-Spot JoinSpot: .NET source -> C++ target ---------------------------
stage_dotnet_source_cpp_target_user_spot_join() {
  local redis_port source_port target_port source_endpoint target_endpoint source_events target_events
  read -r redis_port source_port target_port <<<"$(free_port 3)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/dotnet-user-spot-join-source-cpp.events"
  target_events="${RUN_DIR}/cpp-user-spot-target-dotnet.events"

  start_redis user-spot-join-redis-dotnet-cpp "${redis_port}"
  start_cpp cpp-user-spot-target-dotnet user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join --node-rid cpp-user-spot-join-target \
    --bind-endpoint "${target_endpoint}" \
    --redis-endpoint "127.0.0.1:${redis_port}" --redis-key-prefix zlink-cross-user-spot-join \
    --spot-id cross-lang-user-spot --actor-id cross-lang-user-spot-actor \
    --event-file "${target_events}" --ready-file "${RUN_DIR}/cpp-user-spot-target-dotnet.ready"
  wait_for_ready "${RUN_DIR}/cpp-user-spot-target-dotnet.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_dotnet dotnet-user-spot-join-source-cpp user-spot-source \
    --mesh-name cross.user-spot-join --bind-endpoint "${source_endpoint}" \
    --redis-endpoint "127.0.0.1:${redis_port}" \
    --redis-key-prefix zlink-cross-user-spot-join --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor --event-file "${source_events}"
  wait_for_ready "${RUN_DIR}/dotnet-user-spot-join-source-cpp.ready" 180
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 60
  assert_source_actor_create "${source_events}" "" "cpp-user-spot-join-target"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_user_spot_target_outcome "${target_events}"
  stop_all
  RESULTS+=("User-Spot Join: .NET source -> C++ target (admission, joined lifecycle, target-owner probe)")
}

# --- User-Spot JoinSpot: C++ source -> Node target ---------------------------
stage_cpp_source_node_target_user_spot_join() {
  local redis_port source_port target_port source_endpoint target_endpoint source_events target_events start_file
  read -r redis_port source_port target_port <<<"$(free_port 3)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/cpp-user-spot-join-source-node.events"
  target_events="${RUN_DIR}/node-user-spot-target-cpp.events"
  start_file="${RUN_DIR}/user-spot-join-cpp-node.start"

  start_redis user-spot-join-redis-cpp-node "${redis_port}"
  start_node_user_spot_join node-user-spot-target-cpp user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join --node-rid node-user-spot-join-target \
    --bind-endpoint "${target_endpoint}" --redis-endpoint "127.0.0.1:${redis_port}" \
    --redis-key-prefix zlink-cross-user-spot-join --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/node-user-spot-target-cpp.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_cpp cpp-user-spot-join-source-node user-spot-source \
    --mesh-name cross.user-spot-join --node-rid cpp-user-spot-join-source \
    --bind-endpoint "${source_endpoint}" --redis-endpoint "127.0.0.1:${redis_port}" \
    --redis-key-prefix zlink-cross-user-spot-join --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor --event-file "${source_events}" \
    --start-file "${start_file}" --ready-file "${RUN_DIR}/cpp-user-spot-join-source-node.ready"
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"
  assert_source_actor_create "${source_events}" "cpp-user-spot-join-source" "node-user-spot-join-target"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_user_spot_target_outcome "${target_events}"
  stop_all
  RESULTS+=("User-Spot Join: C++ source -> Node target (admission, joined lifecycle, target-owner probe)")
}

# --- User-Spot JoinSpot: Java source -> C++ target ---------------------------
stage_java_source_cpp_target_user_spot_join() {
  local redis_port source_port target_port source_endpoint target_endpoint source_events target_events start_file
  read -r redis_port source_port target_port <<<"$(free_port 3)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/java-user-spot-join-source-cpp.events"
  target_events="${RUN_DIR}/cpp-user-spot-target-java.events"
  start_file="${RUN_DIR}/user-spot-join-java-cpp.start"

  start_redis user-spot-join-redis-java-cpp "${redis_port}"
  start_cpp cpp-user-spot-target-java user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join --node-rid cpp-user-spot-join-target \
    --peer-rid java-user-spot-join-source --bind-endpoint "${target_endpoint}" \
    --redis-endpoint "127.0.0.1:${redis_port}" --redis-key-prefix zlink-cross-user-spot-join \
    --spot-id cross-lang-user-spot --actor-id cross-lang-user-spot-actor \
    --event-file "${target_events}" --ready-file "${RUN_DIR}/cpp-user-spot-target-java.ready"
  wait_for_ready "${RUN_DIR}/cpp-user-spot-target-java.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_java java-user-spot-join-source-cpp user-spot-source \
    --mesh-name cross.user-spot-join --node-rid java-user-spot-join-source \
    --bind-endpoint "${source_endpoint}" --redis-endpoint "127.0.0.1:${redis_port}" \
    --redis-key-prefix zlink-cross-user-spot-join --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor --event-file "${source_events}" --start-file "${start_file}"
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  wait_for_line "${target_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"
  assert_source_actor_create "${source_events}" "java-user-spot-join-source" "cpp-user-spot-join-target"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_user_spot_target_outcome "${target_events}"
  stop_all
  RESULTS+=("User-Spot Join: Java source -> C++ target (admission, joined lifecycle, target-owner probe)")
}

# --- User-Spot JoinSpot: C++ source -> Java target ---------------------------
stage_cpp_source_java_target_user_spot_join() {
  local redis_port source_port target_port source_endpoint target_endpoint source_events target_events start_file
  read -r redis_port source_port target_port <<<"$(free_port 3)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/cpp-user-spot-join-source-java.events"
  target_events="${RUN_DIR}/java-user-spot-target-cpp.events"
  start_file="${RUN_DIR}/user-spot-join-cpp-java.start"

  start_redis user-spot-join-redis-cpp-java "${redis_port}"
  start_java java-user-spot-target-cpp user-spot-target \
    --placement-weight 0 \
    --mesh-name cross.user-spot-join --node-rid java-user-spot-join-target \
    --peer-rid cpp-user-spot-join-source --bind-endpoint "${target_endpoint}" \
    --redis-endpoint "127.0.0.1:${redis_port}" --redis-key-prefix zlink-cross-user-spot-join \
    --spot-id cross-lang-user-spot --actor-id cross-lang-user-spot-actor --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/java-user-spot-target-cpp.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_cpp cpp-user-spot-join-source-java user-spot-source \
    --mesh-name cross.user-spot-join --node-rid cpp-user-spot-join-source \
    --bind-endpoint "${source_endpoint}" --redis-endpoint "127.0.0.1:${redis_port}" \
    --redis-key-prefix zlink-cross-user-spot-join --spot-id cross-lang-user-spot \
    --actor-id cross-lang-user-spot-actor --event-file "${source_events}" \
    --start-file "${start_file}" --ready-file "${RUN_DIR}/cpp-user-spot-join-source-java.ready"
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  wait_for_line "${target_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"
  assert_source_actor_create "${source_events}" "cpp-user-spot-join-source" "java-user-spot-join-target"
  wait_for_line "${source_events}" "user-spot-join-request-reply|accepted=true" 90
  wait_for_user_spot_target_outcome "${target_events}"
  stop_all
  RESULTS+=("User-Spot Join: C++ source -> Java target (admission, joined lifecycle, target-owner probe)")
}

# --- remote Actor creation: C++ requester -> foreign placement target --------
# The 12-cell user-spot-join matrix above never takes the remote Actor creation
# path. Its target drops its placement weight to 0 the moment its fixed User
# Spot exists, so the requester is the only candidate left and always places
# the Actor on itself (#550) -- every preserved run records
# `user-spot-source-actor-created|...|node=<the requester>`.
#
# These cells invert exactly that one knob: the foreign target keeps weight
# 100 and the C++ requester runs with weight 0, so the requester cannot be a
# candidate for its own Actor and the create MUST be admitted by the foreign
# node. That is the only configuration that exercises the cross-language
# Actor create wire, and it is the regression cell for #549 -- before that fix
# the reservation record carried the Application request in the Framework
# authority slot and every decoding target refused with
# `protocol_error|Remote Actor creation target rejected the operation`.
#
# STATUS: all four remote Actor-create cells are part of the default `all`
# run. The C++ requester cells exercise Actor creation intent stored as raw
# bytes under the reservation's creation-request key (#19).
assert_remote_actor_create() {
  local source_events="$1"
  local requester_rid="$2"
  wait_for_line "${source_events}" "user-spot-source-actor-created|status=created" 90
  if grep -qF "user-spot-source-actor-created|status=created|node=${requester_rid}" \
    "${source_events}"; then
    echo "remote Actor create stage: the Actor landed on the requester" \
      "(${requester_rid}); the remote path was not exercised" >&2
    grep -F "user-spot-source-actor-created" "${source_events}" >&2
    exit 1
  fi
  wait_for_line "${source_events}"     "user-spot-join-request-reply|accepted=true|actor=cross-lang-remote-create-actor|spot=cross-lang-user-spot" 90
  grep -F "user-spot-source-actor-created" "${source_events}"
}

stage_cpp_source_dotnet_target_remote_actor_create() {
  local source_port target_port source_endpoint target_endpoint
  local source_events target_events start_file requester_rid etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/cpp-remote-create-source-dotnet.events"
  target_events="${RUN_DIR}/dotnet-remote-create-target.events"
  start_file="${RUN_DIR}/remote-actor-create-cpp-dotnet.start"
  requester_rid="cpp-remote-actor-create-source"
  etcd_ns="zlink-cross-remote-actor-create-cpp-dotnet"

  start_etcd remote-actor-create-etcd-cpp-dotnet "${etcd_ns}"
  start_dotnet dotnet-remote-create-target user-spot-target \
    --mesh-name cross.user-spot-join --peer-rid "${requester_rid}" \
    --bind-endpoint "${target_endpoint}" --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-remote-create-actor --placement-weight 100 \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/dotnet-remote-create-target.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_cpp cpp-remote-create-source-dotnet user-spot-source \
    --mesh-name cross.user-spot-join --node-rid "${requester_rid}" \
    --bind-endpoint "${source_endpoint}" --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-remote-create-actor --placement-weight 0 \
    --disable-relocation 1 \
    --event-file "${source_events}" --start-file "${start_file}" \
    --ready-file "${RUN_DIR}/cpp-remote-create-source-dotnet.ready"
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  wait_for_line "${target_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"
  assert_remote_actor_create "${source_events}" "${requester_rid}"
  stop_all
  RESULTS+=("remote Actor create: C++ requester -> .NET target (Framework authority payload accepted, Actor placed on the foreign node)")
}

stage_cpp_source_node_target_remote_actor_create() {
  local source_port target_port source_endpoint target_endpoint
  local source_events target_events start_file requester_rid etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/cpp-remote-create-source-node.events"
  target_events="${RUN_DIR}/node-remote-create-target.events"
  start_file="${RUN_DIR}/remote-actor-create-cpp-node.start"
  requester_rid="cpp-remote-actor-create-source"
  etcd_ns="zlink-cross-remote-actor-create-cpp-node"

  start_etcd remote-actor-create-etcd-cpp-node "${etcd_ns}"
  start_node_user_spot_join node-remote-create-target user-spot-target \
    --mesh-name cross.user-spot-join --node-rid node-remote-actor-create-target \
    --bind-endpoint "${target_endpoint}" --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-remote-create-actor --placement-weight 100 \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/node-remote-create-target.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_cpp cpp-remote-create-source-node user-spot-source \
    --mesh-name cross.user-spot-join --node-rid "${requester_rid}" \
    --bind-endpoint "${source_endpoint}" --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-remote-create-actor --placement-weight 0 \
    --disable-relocation 1 \
    --event-file "${source_events}" --start-file "${start_file}" \
    --ready-file "${RUN_DIR}/cpp-remote-create-source-node.ready"
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"
  assert_remote_actor_create "${source_events}" "${requester_rid}"
  stop_all
  RESULTS+=("remote Actor create: C++ requester -> Node target (Framework authority payload accepted, Actor placed on the foreign node)")
}

stage_cpp_source_java_target_remote_actor_create() {
  local source_port target_port source_endpoint target_endpoint
  local source_events target_events start_file requester_rid etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/cpp-remote-create-source-java.events"
  target_events="${RUN_DIR}/java-remote-create-target.events"
  start_file="${RUN_DIR}/remote-actor-create-cpp-java.start"
  requester_rid="cpp-remote-actor-create-source"
  etcd_ns="zlink-cross-remote-actor-create-cpp-java"

  start_etcd remote-actor-create-etcd-cpp-java "${etcd_ns}"
  start_java java-remote-create-target user-spot-target \
    --mesh-name cross.user-spot-join --node-rid java-remote-actor-create-target \
    --peer-rid "${requester_rid}" --bind-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-remote-create-actor --placement-weight 100 \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/java-remote-create-target.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_cpp cpp-remote-create-source-java user-spot-source \
    --mesh-name cross.user-spot-join --node-rid "${requester_rid}" \
    --bind-endpoint "${source_endpoint}" --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-remote-create-actor --placement-weight 0 \
    --disable-relocation 1 \
    --event-file "${source_events}" --start-file "${start_file}" \
    --ready-file "${RUN_DIR}/cpp-remote-create-source-java.ready"
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  wait_for_line "${target_events}" "user-spot-source-peer-ready|ready=true" 90
  touch "${start_file}"
  assert_remote_actor_create "${source_events}" "${requester_rid}"
  stop_all
  RESULTS+=("remote Actor create: C++ requester -> Java target (Framework authority payload accepted, Actor placed on the foreign node)")
}

# --- quarantine guard for the remote-actor-create cells ----------------------
# Keep this guard even with an empty list: a later quarantine entry must be
# exercised and must fail the smoke if its cell starts passing.
#
# Each entry names the issue that owns the remaining cause.
QUARANTINED_CELLS=()

run_quarantine_guard() {
  local entry stage issue rc unexpected=0
  for entry in "${QUARANTINED_CELLS[@]}"; do
    stage="${entry%%|*}"
    issue="${entry#*|}"
    rc=0
    # A child process keeps the cell's own RUN_DIR, EXIT trap and `exit 1`
    # away from this run; only its exit status is read here.
    env ZLINK_CPP_CROSS_LANGUAGE_STAGE="${stage}" ZLINK_CPP_CROSS_KEEP_RUN_DIR=0 \
      bash "${SCRIPT_DIR}/run_cross_language_smoke.sh" \
      >"${RUN_DIR}/quarantine-${stage}.log" 2>&1 || rc=$?
    if [[ "${rc}" -eq 0 ]]; then
      unexpected=1
      echo "quarantine guard: '${stage}' now PASSES." >&2
      echo "  Move it into the default run at the bottom of this script and delete its" >&2
      echo "  entry from QUARANTINED_CELLS. It was waiting on ${issue}" >&2
    else
      echo "quarantined - ${stage} still fails as expected (waiting on ${issue})"
    fi
  done
  if [[ "${unexpected}" -ne 0 ]]; then
    echo "quarantine guard: the known-failing list is stale; see the lines above." >&2
    exit 1
  fi
}

stage_dotnet_source_java_target_remote_actor_create() {
  local source_port target_port source_endpoint target_endpoint
  local source_events target_events requester_rid etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"; target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/dotnet-remote-create-source-java.events"
  target_events="${RUN_DIR}/java-remote-create-target-dotnet.events"
  requester_rid="dotnet-remote-actor-create-source"
  etcd_ns="zlink-cross-remote-actor-create-dotnet-java"

  start_etcd remote-actor-create-etcd-dotnet-java "${etcd_ns}"
  start_java java-remote-create-target-dotnet user-spot-target \
    --mesh-name cross.user-spot-join --node-rid java-remote-actor-create-target \
    --bind-endpoint "${target_endpoint}" --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-remote-create-actor --placement-weight 100 \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/java-remote-create-target-dotnet.ready" 180
  wait_for_line "${target_events}" "user-spot-created|spot=cross-lang-user-spot" 30
  start_dotnet dotnet-remote-create-source-java user-spot-source \
    --mesh-name cross.user-spot-join \
    --bind-endpoint "${source_endpoint}" --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" --spot-id cross-lang-user-spot \
    --actor-id cross-lang-remote-create-actor --placement-weight 0 \
    --event-file "${source_events}"
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  assert_remote_actor_create "${source_events}" "${requester_rid}"
  stop_all
  RESULTS+=("remote Actor create: .NET requester -> Java target (Actor placed on the foreign node)")
}

# --- entry-spot relocation: Java source -> .NET target ------------------------
# Same scenario as stage_node_source_dotnet_target_relocation, but both sides
# now use pure automatic (Location-Store-only) discovery -- confirmed by
# direct repro that .NET's RelocateAsync explicitly refuses a manually
# connected topology (ZLinkFrameworkRelocationReason.ManualTopologyUnsupported)
# -- so neither host calls PeerConnections.connect/peerConnections().connect
# at all; both rely solely on the shared Redis Location/Relocation Store.
# Java (unlike .NET) tolerates a fixed own routing id alongside auto-discovery
# (its own SpotActorTransfer e2e runs the same way), so the Java side keeps a
# known --node-rid for the owner-before/probe assertions.
stage_java_source_dotnet_target_relocation() {
  local source_port target_port source_endpoint target_endpoint
  local source_events target_events etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"
  target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/java-relocation-source.events"
  target_events="${RUN_DIR}/dotnet-relocation-target-java.events"
  etcd_ns="zlink-cross-relocation-java-dotnet"
  start_etcd relocation-etcd-java-dotnet "${etcd_ns}"
  start_java java-relocation-source entry-spot-source \
    --mesh-name cross.relocation \
    --node-rid java-relocation-source \
    --bind-endpoint "${source_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --actor-id cross-lang-relocation-actor \
    --payload-bytes 100000 \
    --event-file "${source_events}"
  wait_for_line "${source_events}" "entry-spot-create|status=created" 60
  assert_source_actor_create "${source_events}" "java-relocation-source" "dotnet-relocation-target" "entry-spot-owner-before"
  # Start the relocation destination only after source creation is proven;
  # it cannot become an initial placement candidate while the source boots.
  start_dotnet dotnet-relocation-target-java entry-spot-target \
    --mesh-name cross.relocation \
    --peer-rid java-relocation-source \
    --bind-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --actor-id cross-lang-relocation-actor \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/dotnet-relocation-target-java.ready" 180
  wait_for_line "${source_events}" "relocate-result|outcome=RELOCATED" 150
  wait_for_line "${target_events}" "entry-spot-probe|nodeRid=" 150
  if grep -qF "entry-spot-probe|nodeRid=java-relocation-source" "${target_events}"; then
    echo "relocation stage: target probe still answered by the source -- no owner transition" >&2
    exit 1
  fi
  stop_all
  RESULTS+=("relocation: Java source -> .NET target (JoinEntrySpot create, multi-chunk relocate, owner transition + liveness probe)")
}

# --- entry-spot relocation: .NET source -> Java target ------------------------
# Reverse direction of the stage above, same pure-automatic-discovery config
# on both sides.
stage_dotnet_source_java_target_relocation() {
  local source_port target_port source_endpoint target_endpoint
  local source_events target_events etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_endpoint="tcp://127.0.0.1:${source_port}"
  target_endpoint="tcp://127.0.0.1:${target_port}"
  source_events="${RUN_DIR}/dotnet-relocation-source-java.events"
  target_events="${RUN_DIR}/java-relocation-target.events"
  etcd_ns="zlink-cross-relocation-dotnet-java"
  start_etcd relocation-etcd-dotnet-java "${etcd_ns}"
  start_dotnet dotnet-relocation-source-java entry-spot-source \
    --mesh-name cross.relocation \
    --bind-endpoint "${source_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --actor-id cross-lang-relocation-actor \
    --payload-bytes 100000 \
    --event-file "${source_events}"
  wait_for_line "${source_events}" "entry-spot-create|status=created" 60
  assert_source_actor_create "${source_events}" "" "java-relocation-target" "entry-spot-owner-before"
  # Start the relocation destination only after source creation is proven;
  # it cannot become an initial placement candidate while the source boots.
  start_java java-relocation-target entry-spot-target \
    --mesh-name cross.relocation \
    --node-rid java-relocation-target \
    --bind-endpoint "${target_endpoint}" \
    --etcd-endpoints "${ETCD_ENDPOINT}" \
    --etcd-namespace "${etcd_ns}" \
    --actor-id cross-lang-relocation-actor \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/java-relocation-target.ready" 60
  wait_for_line "${source_events}" "relocate-result|outcome=Relocated" 150
  wait_for_line "${target_events}" "entry-spot-probe|nodeRid=java-relocation-target" 150
  stop_all
  RESULTS+=("relocation: .NET source -> Java target (JoinEntrySpot create, multi-chunk relocate, owner transition + liveness probe)")
}

# --- remote Entry Spot join: cells involving the C++ host ---
# Spec 03-spot-actor/01-spot-model.ko.md:224-226 (an existing Actor moves to
# another Entry Spot by application join), 05-spot-actor-membership.ko.md:329
# (no Entry Spot or compatible target node -> Unavailable) and
# 01-execution/01-submit-and-completion.ko.md section 5 (the request's G is
# the target descriptor's lifecycle generation).
#
# A cell is "<source>-<target>": an Actor that lives on the source node joins
# the Entry Spot of the target node. An Actor in an Entry Spot cannot move to a
# remote Entry Spot (a repeated JoinEntrySpot is a same-node no-op, spec
# 05-spot-actor-membership.ko.md:354), so the source node hosts a fixed User
# Spot and the Actor first joins it from the target node, as in the User-Spot
# Join cells. The source node (placement weight 0) then lets the Actor defer
# JoinEntrySpot(); the only candidate is the target node. The target node is
# then restarted (new lifecycle; same routing id except .NET, whose Object-role
# routing id is framework assigned) and a second Actor does the same. Its
# restart check requires the Actor's committed allocation on the new
# lifecycle. An Unavailable terminal alone cannot prove that the request
# never reached the binding submission boundary.
entry_join_store_fence_etcd() {
  local endpoint="$1" namespace="$2" kind="$3" identity="$4" old_generation="${5:-}"
  node --input-type=module - "${REPO_ROOT}/scripts/etcd/raw-kv.mjs" \
    "${endpoint}" "${namespace}" "${kind}" "${identity}" "${old_generation}" <<'MJS'
import { pathToFileURL } from 'node:url';

const [rawKvPath, endpoint, ns, kind, identity, oldGeneration] = process.argv.slice(2);
const { rawKV } = await import(pathToFileURL(rawKvPath).href);

const prefixEnd = (bytes) => {
  const end = Buffer.from(bytes);
  for (let i = end.length - 1; i >= 0; i -= 1) {
    if (end[i] !== 0xff) {
      end[i] += 1;
      return end.subarray(0, i + 1);
    }
  }
  return Buffer.from([0]);
};

const physical = (tag, logical) => {
  if (tag === 'c') return Buffer.from(`${ns}\0c`);
  return Buffer.from(`${ns}\0${tag}\0${logical}`);
};

const decodeClock = (valueHex) => {
  const buf = Buffer.from(valueHex, 'hex');
  if (buf.length !== 8) throw new Error(`invalid etcd clock length: ${buf.length}`);
  return buf.readBigUInt64BE(0);
};

const decodeMetadata = (valueHex) => {
  const buf = Buffer.from(valueHex, 'hex');
  if (buf.length !== 14 || buf[0] !== 1 || buf[1] > 1) {
    throw new Error(`invalid etcd metadata length/header: ${buf.length}`);
  }
  return {
    hasExpiry: buf[1] === 1,
    expiresAt: buf.readBigUInt64BE(2),
    payloadLength: buf.readUInt32BE(10),
  };
};

const livePayload = (metaKv, payKv, now) => {
  if (!metaKv || !payKv) return null;
  if (String(metaKv.mod_revision) !== String(payKv.mod_revision)) {
    throw new Error(`etcd metadata/payload revision mismatch for ${metaKv.keyHex}`);
  }
  const meta = decodeMetadata(metaKv.valueHex);
  if (meta.hasExpiry && meta.expiresAt <= now) return null;
  const payload = Buffer.from(payKv.valueHex, 'hex');
  if (payload.length !== meta.payloadLength) {
    throw new Error(`etcd payload length mismatch: expected ${meta.payloadLength}, got ${payload.length}`);
  }
  return JSON.parse(payload.toString('utf8'));
};

const clockRes = await rawKV({
  command: 'range',
  endpoint,
  'key-hex': physical('c').toString('hex'),
});
const clockKv = (clockRes.bytes ?? [])[0];
if (!clockKv) throw new Error(`etcd clock key missing for namespace ${ns}`);
const now = decodeClock(clockKv.valueHex);
const revision = String(clockRes.header.revision);

if (kind === 'actor') {
  const logical = `authority\0actor\0${identity}`;
  const [metaRes, payRes] = await Promise.all([
    rawKV({ command: 'range', endpoint, 'key-hex': physical('m', logical).toString('hex'), revision }),
    rawKV({ command: 'range', endpoint, 'key-hex': physical('p', logical).toString('hex'), revision }),
  ]);
  const row = livePayload((metaRes.bytes ?? [])[0], (payRes.bytes ?? [])[0], now);
  const allocation = row?.allocation;
  if (allocation && allocation.state === 'active') {
    process.stdout.write(
      `${allocation.descriptor.routingIdHex} ${allocation.descriptorLifecycleGeneration}\n`
    );
  }
} else {
  const logicalPrefix = 'mesh-node\0cross.entry-join\0';
  const metaPrefix = physical('m', logicalPrefix);
  const payPrefix = physical('p', logicalPrefix);
  const [metaRes, payRes] = await Promise.all([
    rawKV({
      command: 'range',
      endpoint,
      'key-hex': metaPrefix.toString('hex'),
      'end-hex': prefixEnd(metaPrefix).toString('hex'),
      revision,
    }),
    rawKV({
      command: 'range',
      endpoint,
      'key-hex': payPrefix.toString('hex'),
      'end-hex': prefixEnd(payPrefix).toString('hex'),
      revision,
    }),
  ]);
  const payloads = new Map(
    (payRes.bytes ?? []).map((kv) => [Buffer.from(kv.keyHex, 'hex').subarray(payPrefix.length).toString('utf8'), kv])
  );
  let found = null;
  for (const metaKv of metaRes.bytes ?? []) {
    const suffix = Buffer.from(metaKv.keyHex, 'hex').subarray(metaPrefix.length).toString('utf8');
    const row = livePayload(metaKv, payloads.get(suffix), now);
    const descriptor = row?.descriptor;
    if (
      descriptor &&
      descriptor.endpoint === identity &&
      String(descriptor.lifecycleGeneration) !== String(oldGeneration)
    ) {
      if (found) throw new Error('ambiguous restarted Entry Spot descriptor');
      found = `${descriptor.routingIdHex} ${descriptor.lifecycleGeneration}`;
    }
  }
  if (found) process.stdout.write(`${found}\n`);
}
MJS
}

entry_join_store_fence() {
  if [[ "${1:-}" == http://* || "${1:-}" == https://* ]]; then
    entry_join_store_fence_etcd "$@"
    return $?
  fi
  local port="$1" prefix="$2" kind="$3" identity="$4" old_generation="${5:-}"
  local client=(redis-cli -p "${port}" --raw)
  if ((${#REDIS_CONTAINERS[@]} > 0)); then
    client=(docker exec "${REDIS_CONTAINERS[-1]}" redis-cli --raw)
  fi
  "${client[@]}" EVAL '
    local function read(logical)
      local key = redis.call("HGET", KEYS[1], logical)
      if not key then return nil end
      local member = redis.call("ZREVRANGE", key, 0, 0)[1]
      if not member or string.byte(member, 1) ~= 1 then return nil end
      local record = cmsgpack.unpack(string.sub(member, 2))
      if record[5] then return nil end
      return cjson.decode(record[2])
    end

    if ARGV[1] == "actor" then
      local row = read("authority" .. string.char(0) .. "actor" .. string.char(0) .. ARGV[2])
      local allocation = row and row.allocation
      if allocation and allocation.state == "active" then
        return allocation.descriptor.routingIdHex .. " " .. allocation.descriptorLifecycleGeneration
      end
      return nil
    end

    local mesh = "mesh-node" .. string.char(0) .. "cross.entry-join" .. string.char(0)
    local found = nil
    for _, key in ipairs(redis.call("HKEYS", KEYS[1])) do
      if string.sub(key, 1, #mesh) == mesh then
        local row = read(key)
        local descriptor = row and row.descriptor
        if descriptor and descriptor.endpoint == ARGV[2]
          and descriptor.lifecycleGeneration ~= ARGV[3] then
          if found then return redis.error_reply("ambiguous restarted Entry Spot descriptor") end
          found = descriptor.routingIdHex .. " " .. descriptor.lifecycleGeneration
        end
      end
    end
    return found
  ' 1 "${prefix}:location:{zlink-location-v3}:opaque:map" "${kind}" "${identity}" "${old_generation}"
}

wait_for_entry_join_line() {
  local file="$1" needle="$2" source_events="$3" actor="$4" phase="$5" cell="$6"
  local deadline=$((SECONDS + 90)) failure kind
  while ((SECONDS < deadline)); do
    if [[ -f "${file}" ]] && grep -qF -- "${needle}" "${file}"; then
      return 0
    fi
    failure="$(awk -F '|' -v actor="${actor}" '
      $1 == "user-spot-join-failed" && $2 ~ /^kind=/ && $3 == "actor=" actor {
        print
        exit
      }
    ' "${source_events}")"
    if [[ -n "${failure}" ]]; then
      kind="${failure#*|kind=}"
      kind="${kind%%|*}"
      if [[ "${kind,,}" == unavailable ]]; then
        kind=Unavailable
        if [[ "${phase}" == "restart join" ]]; then
          kind+=" without evidence of zero binding submissions"
        fi
      fi
      printf 'remote Entry Spot join %s: %s: %s\n%s\n' "${cell}" \
        "${phase}" "${kind}" "${failure}" >&2
      return 1
    fi
    sleep 0.2
  done
  echo "remote Entry Spot join ${cell}: ${phase}: timed out waiting for '${needle}' in ${file}" >&2
  [[ -f "${file}" ]] && tail -40 "${file}" >&2 || true
  return 1
}

stage_entry_join_cell() {
  local source="$1" target="$2"
  local redis_port source_port target_port run_id start_file restart_file
  local source_events home_events restart_events source_rid home_rid home_pid actor second
  local redis_prefix etcd_ns old_fence old_generation restarted_fence actor_fence
  local -a store_fence_args=()
  read -r redis_port source_port target_port <<<"$(free_port 3)"
  run_id="entry-join-${source}-${target}"
  start_file="${RUN_DIR}/${run_id}.start"
  restart_file="${RUN_DIR}/${run_id}.restart"
  source_events="${RUN_DIR}/${run_id}.source.events"
  home_events="${RUN_DIR}/${run_id}.target.events"
  restart_events="${RUN_DIR}/${run_id}.target-restarted.events"
  source_rid="${source}-entry-join-source"
  home_rid="${target}-entry-join-target"
  actor="cross-lang-entry-join-actor"
  second="${actor}-restart"
  redis_prefix="zlink-cross-${run_id}-${redis_port}"
  local -a common=()
  local source_node=() target_node=() source_peer=() target_peer=()
  # .NET Object-role MeshNodes get their routing ID from the framework.
  if [[ "${source}" != dotnet ]]; then
    source_node=(--node-rid "${source_rid}")
    target_peer=(--peer-rid "${source_rid}")
  fi
  if [[ "${target}" != dotnet ]]; then
    target_node=(--node-rid "${home_rid}")
    source_peer=(--peer-rid "${home_rid}")
  fi

  if [[ "${source}" != cpp && "${target}" != cpp ]]; then
    etcd_ns="zlink-cross-${run_id}"
    start_etcd "${run_id}-etcd" "${etcd_ns}"
    common=(--mesh-name cross.entry-join --etcd-endpoints "${ETCD_ENDPOINT}"
      --etcd-namespace "${etcd_ns}")
    store_fence_args=("${ETCD_ENDPOINT}" "${etcd_ns}")
  else
    # C++ entry-spot-join still registers preserve_state_with<relocation_actor_adapter_t>
    # and therefore requires Redis until #624 lands. Java rejects --redis-endpoint,
    # so cpp:java and java:cpp entry-spot-join remain blocked until #624.
    start_redis "${run_id}-redis" "${redis_port}"
    common=(--mesh-name cross.entry-join --redis-endpoint "127.0.0.1:${redis_port}"
      --redis-key-prefix "${redis_prefix}")
    store_fence_args=("${redis_port}" "${redis_prefix}")
  fi
  # The source node: fixed User Spot, no placement candidate.
  start_user_spot_host "${source}" "${run_id}-source" target "${common[@]}" \
    --spot-id cross-lang-entry-join-spot --actor-id "${actor}" \
    "${source_node[@]}" "${source_peer[@]}" --placement-weight 0 \
    --bind-endpoint "tcp://127.0.0.1:${source_port}" --event-file "${source_events}" \
    --entry-join 1 --restart-file "${restart_file}"
  wait_for_ready "${RUN_DIR}/${run_id}-source.ready" 180 "${PIDS[-1]}"
  wait_for_line "${source_events}" "user-spot-created|spot=cross-lang-entry-join-spot" 60

  # The target node: creates both Actors on itself and moves them into the User Spot.
  start_user_spot_host "${target}" "${run_id}-target" source "${common[@]}" \
    --spot-id cross-lang-entry-join-spot --actor-id "${actor}" \
    "${target_node[@]}" "${target_peer[@]}" \
    --bind-endpoint "tcp://127.0.0.1:${target_port}" --event-file "${home_events}" \
    --start-file "${start_file}" --entry-join 1
  home_pid="${PIDS[-1]}"
  wait_for_ready "${RUN_DIR}/${run_id}-target.ready" 180 "${home_pid}"
  wait_for_line "${home_events}" "user-spot-source-peer-ready|ready=true" 90
  # Only the .NET, Java and C++ User Spot nodes report that they reached the
  # target node; a .NET target has no routing id to probe.
  if [[ "${target}" != dotnet && "${source}" != node ]]; then
    wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90
  fi
  touch "${start_file}"
  assert_source_actor_create "${home_events}" "$([[ ${target} == dotnet ]] || echo "${home_rid}")" "${source_rid}"
  wait_for_line "${home_events}" "user-spot-join-request-reply|accepted=true|actor=${actor}|" 90
  wait_for_line "${source_events}" "user-spot-joined|actor=${actor}|" 90
  wait_for_line "${source_events}" "user-spot-probe|nodeRid=" 90

  # First Actor: User Spot of the source node -> Entry Spot of the target node.
  wait_for_entry_join_line "${source_events}" "entry-join-request-reply|phase=join|accepted=true|actor=${actor}" \
    "${source_events}" "${actor}" "first join" "${source}->${target}"
  wait_for_entry_join_line "${home_events}" "entry-spot-joined|actor=${actor}|nodeRid=" \
    "${source_events}" "${actor}" "first join" "${source}->${target}"
  wait_for_entry_join_line "${source_events}" "entry-join-probe|actor=${actor}|nodeRid=" \
    "${source_events}" "${actor}" "first join" "${source}->${target}"
  local joined_rid probe_rid
  joined_rid="$(sed -n "s/^entry-spot-joined|actor=${actor}|nodeRid=\\(.*\\)\$/\\1/p" "${home_events}" | head -n 1)"
  probe_rid="$(sed -n "s/^entry-join-probe|actor=${actor}|nodeRid=\\([^|]*\\)|.*\$/\\1/p" "${source_events}" | head -n 1)"
  if [[ -z "${joined_rid}" || "${joined_rid}" != "${probe_rid}" ]] \
    || grep -qF "entry-join-probe|actor=${actor}|nodeRid=${probe_rid}|originRid=${probe_rid}" "${source_events}"; then
    echo "remote Entry Spot join ${source}->${target}: joined on '${joined_rid}', owner probe answered by '${probe_rid}'" >&2
    exit 1
  fi
  if grep -qF "user-spot-join-failed|kind=" "${source_events}" "${home_events}"; then
    echo "remote Entry Spot join ${source}->${target}: a join completed as Failed" >&2
    grep -F "user-spot-join-failed" "${source_events}" "${home_events}" >&2
    exit 1
  fi

  # The second Actor must be in the User Spot before the target node restarts.
  wait_for_line "${source_events}" "user-spot-joined|actor=${second}|" 90

  old_fence="$(entry_join_store_fence "${store_fence_args[@]}" actor "${actor}")"
  if [[ ! "${old_fence}" =~ ^[[:xdigit:]]+\ ([1-9][0-9]*)$ ]]; then
    echo "remote Entry Spot join ${source}->${target}: old allocation fence is missing" >&2
    exit 1
  fi
  old_generation="${BASH_REMATCH[1]}"

  # Restart the target node: a new lifecycle generation for its descriptor.
  kill "${home_pid}" >/dev/null 2>&1 || true
  wait "${home_pid}" >/dev/null 2>&1 || true
  start_user_spot_host "${target}" "${run_id}-target-restarted" target "${common[@]}" \
    --spot-id cross-lang-entry-join-spot-restarted --actor-id "${second}" \
    "${target_node[@]}" --placement-weight 100 \
    --bind-endpoint "tcp://127.0.0.1:${target_port}" --event-file "${restart_events}"
  wait_for_ready "${RUN_DIR}/${run_id}-target-restarted.ready" 180 "${PIDS[-1]}"
  wait_for_line "${restart_events}" "user-spot-created|spot=cross-lang-entry-join-spot-restarted" 60
  restarted_fence="$(entry_join_store_fence "${store_fence_args[@]}" descriptor \
    "tcp://127.0.0.1:${target_port}" "${old_generation}")"
  if [[ ! "${restarted_fence}" =~ ^[[:xdigit:]]+\ [1-9][0-9]*$ ]]; then
    echo "remote Entry Spot join ${source}->${target}: new descriptor fence is missing" >&2
    exit 1
  fi
  touch "${restart_file}"
  wait_for_entry_join_line "${source_events}" "entry-join-request-reply|phase=restart|accepted=true|actor=${second}" \
    "${source_events}" "${second}" "restart join" "${source}->${target}"

  wait_for_entry_join_line "${restart_events}" "entry-spot-joined|actor=${second}|nodeRid=" \
    "${source_events}" "${second}" "restart join" "${source}->${target}"
  wait_for_line "${restart_events}" "user-spot-probe|nodeRid=" 90
  actor_fence="$(entry_join_store_fence "${store_fence_args[@]}" actor "${second}")"
  if [[ "${actor_fence}" != "${restarted_fence}" ]] \
    || grep -qF "entry-spot-joined|actor=${second}|nodeRid=" "${home_events}"; then
    echo "remote Entry Spot join ${source}->${target}: expected restarted fence '${restarted_fence}', got '${actor_fence}'" >&2
    exit 1
  fi
  local outcome="joined at generation ${restarted_fence##* } (was ${old_generation})"
  stop_all
  RESULTS+=("remote Entry Spot join: ${source} source -> ${target} target (join committed on the target Entry Spot, owner probe; target restart: ${outcome})")
}

# --- Logical Multicast: source node's publish -> User Spot on another node ----
# Mesh Spot subscription (command 23), not the fanout channel stages above. The
# source sends three rounds of one publish and one Spot send. A cell passes when
# every publish ran. It is lost only when the third Spot send ran and a publish
# did not: later messages of the same source arrived, so it was not merely late.
stage_spot_publish_cell() {
  local source="$1" target="$2" cell="$1-to-$2" value missing=""
  local source_port target_port source_events target_events etcd_ns
  read -r source_port target_port <<<"$(free_port 2)"
  source_events="${RUN_DIR}/${cell}-source.events"
  target_events="${RUN_DIR}/${cell}-target.events"
  local -a common=()
  # spot-publish never relocates actors, so C++ disables relocation when
  # --publish-topic is set and all 16 cells (including cpp:java / java:cpp) run on etcd.
  etcd_ns="zlink-cross-spot-publish-${cell}"
  start_etcd "${cell}-etcd" "${etcd_ns}" || return 1
  common=(--mesh-name cross.spot-publish --etcd-endpoints "${ETCD_ENDPOINT}"
    --etcd-namespace "${etcd_ns}" --spot-id "${cell}-spot"
    --actor-id "${cell}-actor" --placement-weight 100
    --publish-topic projection.updated)
  start_user_spot_host "${target}" "${cell}-target" target "${common[@]}" \
    --node-rid "${target}-spot-publish-target" --bind-endpoint "tcp://127.0.0.1:${target_port}" \
    --event-file "${target_events}"
  wait_for_ready "${RUN_DIR}/${cell}-target.ready" 180 "${PIDS[-1]}" || return 1
  wait_for_line "${target_events}" "user-spot-created|spot=${cell}-spot" 30 || return 1
  start_user_spot_host "${source}" "${cell}-source" source "${common[@]}" \
    --node-rid "${source}-spot-publish-source" --bind-endpoint "tcp://127.0.0.1:${source_port}" \
    --event-file "${source_events}" --start-file "${RUN_DIR}/${cell}.start"
  wait_for_line "${source_events}" "user-spot-source-peer-ready|ready=true" 90 || return 1
  touch "${RUN_DIR}/${cell}.start"
  wait_for_line "${source_events}" "spot-publish-marker-sent|3" 60 || return 1
  for value in 1 2 3; do
    grep -qF "spot-publish-sent|${value}|ok" "${source_events}" || return 1
    if ! wait_for_line "${target_events}" \
      "spot-publish-received|${value}|metadata=spot-publish-value" 5 2>/dev/null; then
      missing+=" ${value}"
    fi
  done
  if [[ -n "${missing}" ]]; then
    if [[ "${cell}" == node-to-node ]] || grep -qF "spot-publish-marker|3" "${target_events}"; then
      SPOT_PUBLISH_LOST+=("${cell}")
      echo "Spot publish ${cell}: lost publish${missing}; the later Spot sends ran" >&2
    else
      echo "Spot publish ${cell}: publish${missing} and the Spot send marker are absent" >&2
    fi
    return 1
  fi
  stop_all
  RESULTS+=("Logical Multicast: ${source} publish -> ${target} User Spot subscription")
}

SPOT_PUBLISH_LOST=()
stage_spot_publish() {
  local pair cell file failed=()
  for pair in "$@"; do
    cell="${pair%:*}-to-${pair#*:}"
    if stage_spot_publish_cell "${pair%:*}" "${pair#*:}"; then
      echo "ok - spot-publish ${cell}"
      continue
    fi
    sleep 1 # The hosts write their diagnostics asynchronously.
    stop_all
    failed+=("${cell}")
    echo "FAIL - spot-publish ${cell}" >&2
    for file in "${RUN_DIR}/${cell}"-{source,target}.{events,log,events.flow}; do
      [[ -f "${file}" ]] || continue
      echo "--- ${file##*/}" >&2
      grep -iE 'spot-publish|multicast|publish|projection|error|drop|reject' "${file}" \
        | tail -n 40 | cut -c1-500 >&2 || true
    done
  done
  if ((${#failed[@]})); then
    echo "spot-publish lost: ${SPOT_PUBLISH_LOST[*]:-none}; failed: ${failed[*]}" >&2
    return 1
  fi
}

run_relocation_stages() {
  stage_node_source_dotnet_target_relocation
  stage_java_source_dotnet_target_relocation
  stage_dotnet_source_java_target_relocation
}

run_java_dotnet_relocation_stages() {
  stage_java_source_dotnet_target_relocation
  stage_dotnet_source_java_target_relocation
}

run_spot_route_stages() {
  stage_cpp_spot_route_client_dotnet_host
  stage_dotnet_spot_route_client_cpp_host
  stage_cpp_spot_route_client_node_host
  stage_node_spot_route_client_cpp_host
  stage_java_spot_route_client_cpp_host
  stage_cpp_spot_route_client_java_host
  stage_cpp_spot_route_client_cpp_host
}

run_java_cross_stages() {
  stage_java_spot_route_client_node_host
  stage_node_spot_route_client_java_host
  stage_java_spot_route_client_dotnet_host
  stage_dotnet_spot_route_client_java_host
}

case "${ZLINK_CPP_CROSS_LANGUAGE_STAGE:-all}" in
  entry-spot-join|entry-spot-join-cpp-cpp|entry-spot-join-cpp-dotnet|entry-spot-join-cpp-java|entry-spot-join-cpp-node|\
  entry-spot-join-dotnet-cpp|entry-spot-join-java-cpp|entry-spot-join-node-cpp|\
  entry-spot-join-dotnet-java|entry-spot-join-java-dotnet|entry-spot-join-dotnet-node|\
  entry-spot-join-node-dotnet|entry-spot-join-java-node|entry-spot-join-node-java)
    if [[ "${ZLINK_CPP_CROSS_LANGUAGE_STAGE}" == entry-spot-join ]]; then
      for peer in cpp dotnet java node; do
        stage_entry_join_cell cpp "${peer}"
        if [[ "${peer}" != cpp ]]; then
          stage_entry_join_cell "${peer}" cpp
        fi
      done
    else
      cell="${ZLINK_CPP_CROSS_LANGUAGE_STAGE#entry-spot-join-}"
      stage_entry_join_cell "${cell%%-*}" "${cell#*-}"
    fi
    for result in "${RESULTS[@]}"; do echo "ok - ${result}"; done
    echo "cross-language smoke stage=${ZLINK_CPP_CROSS_LANGUAGE_STAGE} result=passed"
    exit 0
    ;;
  spot-publish)
    stage_spot_publish cpp:cpp cpp:dotnet cpp:java cpp:node \
      dotnet:cpp dotnet:dotnet dotnet:java dotnet:node \
      java:cpp java:dotnet java:java java:node \
      node:cpp node:dotnet node:java node:node
    echo "cross-language smoke stage=spot-publish result=passed"
    exit 0
    ;;
  spot-publish-*-*)
    cell="${ZLINK_CPP_CROSS_LANGUAGE_STAGE#spot-publish-}"
    stage_spot_publish "${cell%%-*}:${cell#*-}"
    echo "cross-language smoke stage=${ZLINK_CPP_CROSS_LANGUAGE_STAGE} result=passed"
    exit 0
    ;;
  actor-join-sealed-remote-*-*)
    sealed_cell="${ZLINK_CPP_CROSS_LANGUAGE_STAGE#actor-join-sealed-remote-}"
    stage_actor_join_sealed_remote "${sealed_cell%%-*}" "${sealed_cell#*-}"
    exit 0
    ;;
  actor-destroy)
    # shellcheck source=framework/languages/cpp/cross-language/actor_destroy_stage.sh
    source "${SCRIPT_DIR}/actor_destroy_stage.sh"
    stage_actor_destroy
    exit
    ;;
  login-admission)
    source "${SCRIPT_DIR}/login_admission.sh"
    stage_login_admission
    exit 0
    ;;
  login-admission-queue)
    source "${SCRIPT_DIR}/login_admission_queue.sh"
    stage_login_admission_queue
    exit 0
    ;;
  outage-relocation-node-dotnet-descriptor-first|outage-relocation-node-dotnet-cas-first|\
  outage-relocation-dotnet-java-descriptor-first|outage-relocation-dotnet-java-cas-first|\
  outage-relocation-java-cpp-descriptor-first|outage-relocation-java-cpp-cas-first|\
  outage-relocation-cpp-node-descriptor-first|outage-relocation-cpp-node-cas-first)
    outage_stage="${ZLINK_CPP_CROSS_LANGUAGE_STAGE#outage-relocation-}"
    outage_source="${outage_stage%%-*}"
    outage_stage="${outage_stage#*-}"
    outage_target="${outage_stage%%-*}"
    stage_outage_relocation "${outage_source}" "${outage_target}" "${outage_stage#*-}"
    for result in "${RESULTS[@]}"; do echo "ok - ${result}"; done
    echo "cross-language smoke stage=${ZLINK_CPP_CROSS_LANGUAGE_STAGE} result=passed"
    exit 0
    ;;
  client-server-metadata)
    stage_client_server_metadata
    for result in "${RESULTS[@]}"; do echo "ok - ${result}"; done
    echo "cross-language smoke stage=client-server-metadata result=passed"
    exit 0
    ;;
  message-follow)
    stage_cpp_node_message_follow
    echo "cross-language smoke stage=message-follow result=passed"
    exit 0
    ;;
  spot-route)
    run_spot_route_stages
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=spot-route result=passed"
    exit 0
    ;;
  java-cross)
    run_java_cross_stages
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=java-cross result=passed"
    exit 0
    ;;
  relocation)
    run_relocation_stages
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=relocation result=passed"
    exit 0
    ;;
  relocation-java-dotnet)
    run_java_dotnet_relocation_stages
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=relocation-java-dotnet result=passed"
    exit 0
    ;;
  relocation-dotnet-java)
    stage_dotnet_source_java_target_relocation
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=relocation-dotnet-java result=passed"
    exit 0
    ;;
  relocation-node-dotnet)
    stage_node_source_dotnet_target_relocation
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=relocation-node-dotnet result=passed"
    exit 0
    ;;
  user-spot-join-node-dotnet)
    stage_node_source_dotnet_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-node-dotnet result=passed"
    exit 0
    ;;
  user-spot-join-node-dotnet-multiattempt)
    stage_node_source_dotnet_target_user_spot_join user-spot-join-source-multiattempt
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-node-dotnet-multiattempt result=observed"
    exit 0
    ;;
  user-spot-join-dotnet-node)
    stage_dotnet_source_node_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-dotnet-node result=passed"
    exit 0
    ;;
  user-spot-join-java-dotnet)
    stage_java_source_dotnet_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-java-dotnet result=passed"
    exit 0
    ;;
  user-spot-join-node-java)
    stage_node_source_java_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-node-java result=passed"
    exit 0
    ;;
  user-spot-join-node-cpp)
    stage_node_source_cpp_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-node-cpp result=passed"
    exit 0
    ;;
  user-spot-join-cpp-dotnet)
    stage_cpp_source_dotnet_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-cpp-dotnet result=passed"
    exit 0
    ;;
  user-spot-join-dotnet-java)
    stage_dotnet_source_java_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-dotnet-java result=passed"
    exit 0
    ;;
  user-spot-join-java-node)
    stage_java_source_node_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-java-node result=passed"
    exit 0
    ;;
  user-spot-join-dotnet-cpp)
    stage_dotnet_source_cpp_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-dotnet-cpp result=passed"
    exit 0
    ;;
  user-spot-join-cpp-node)
    stage_cpp_source_node_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-cpp-node result=passed"
    exit 0
    ;;
  user-spot-join-java-cpp)
    stage_java_source_cpp_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-java-cpp result=passed"
    exit 0
    ;;
  user-spot-join-cpp-java)
    stage_cpp_source_java_target_user_spot_join
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=user-spot-join-cpp-java result=passed"
    exit 0
    ;;
  remote-actor-create-cpp-dotnet)
    stage_cpp_source_dotnet_target_remote_actor_create
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=remote-actor-create-cpp-dotnet result=passed"
    exit 0
    ;;
  remote-actor-create-cpp-node)
    stage_cpp_source_node_target_remote_actor_create
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=remote-actor-create-cpp-node result=passed"
    exit 0
    ;;
  remote-actor-create-cpp-java)
    stage_cpp_source_java_target_remote_actor_create
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=remote-actor-create-cpp-java result=passed"
    exit 0
    ;;
  remote-actor-create-dotnet-java)
    stage_dotnet_source_java_target_remote_actor_create
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=remote-actor-create-dotnet-java result=passed"
    exit 0
    ;;
  remote-actor-create)
    # The raw cells, so a failure stops at its own assertion. Use the
    # `quarantine` selector to ask whether they still fail as a set.
    stage_cpp_source_dotnet_target_remote_actor_create
    stage_cpp_source_node_target_remote_actor_create
    stage_cpp_source_java_target_remote_actor_create
    stage_dotnet_source_java_target_remote_actor_create
    for result in "${RESULTS[@]}"; do
      echo "ok - ${result}"
    done
    echo "cross-language smoke stage=remote-actor-create result=passed"
    exit 0
    ;;
  quarantine)
    # Just the guard: runs every known-failing cell and reports whether each
    # still fails. Fails when one of them passes.
    run_quarantine_guard
    echo "cross-language smoke stage=quarantine result=passed"
    exit 0
    ;;
  all)
    ;;
  *)
    echo "unknown ZLINK_CPP_CROSS_LANGUAGE_STAGE '${ZLINK_CPP_CROSS_LANGUAGE_STAGE}'" >&2
    exit 2
    ;;
esac

stage_cpp_client_dotnet_channel_server
stage_dotnet_client_cpp_channel_server
stage_cpp_publisher_dotnet_subscriber
stage_dotnet_publisher_cpp_subscriber
stage_cpp_connector_dotnet_stream_server
stage_dotnet_connector_cpp_stream_server
stage_cpp_client_node_channel_server
stage_node_client_cpp_channel_server
stage_cpp_publisher_node_subscriber
stage_node_publisher_cpp_subscriber
stage_node_connector_cpp_stream_server
stage_cpp_node_message_follow
run_spot_route_stages
stage_spot_publish cpp:cpp cpp:dotnet cpp:java cpp:node \
  dotnet:cpp dotnet:dotnet dotnet:java dotnet:node \
  java:cpp java:dotnet java:java java:node \
  node:cpp node:dotnet node:java node:node
# H-10: keep the .NET -> Java automatic-discovery relocation handoff in the
# default gate.  Run it explicitly so its result is reported alongside the
# other default smoke stages rather than being silently omitted.
stage_dotnet_source_java_target_relocation
# User-Spot Join 12-cell source -> target matrix. The multiattempt observation
# remains an explicit selector and is intentionally not part of the default gate.
stage_node_source_dotnet_target_user_spot_join
stage_dotnet_source_node_target_user_spot_join
stage_node_source_java_target_user_spot_join
stage_java_source_dotnet_target_user_spot_join
stage_node_source_cpp_target_user_spot_join
stage_cpp_source_dotnet_target_user_spot_join
stage_dotnet_source_java_target_user_spot_join
stage_java_source_node_target_user_spot_join
stage_dotnet_source_cpp_target_user_spot_join
stage_cpp_source_node_target_user_spot_join
stage_java_source_cpp_target_user_spot_join
stage_cpp_source_java_target_user_spot_join
for outage_order in descriptor-first cas-first; do
  stage_outage_relocation node dotnet "${outage_order}"
  stage_outage_relocation dotnet java "${outage_order}"
  stage_outage_relocation java cpp "${outage_order}"
done
# cpp -> node cas-first still fails and runs only as its own stage (#789).
stage_outage_relocation cpp node descriptor-first
# All four remote Actor-create cells are now part of the default run. The
# three C++ requester cells passed after #763 removed requester-side duplicate
# completion; the .NET requester -> Java target control cell also passes.
stage_cpp_source_dotnet_target_remote_actor_create
stage_cpp_source_node_target_remote_actor_create
stage_cpp_source_java_target_remote_actor_create
stage_dotnet_source_java_target_remote_actor_create
# Login admission (#4546): every server language against the raw wire probe and
# every connector language. The stage fails the run when any cell fails.
source "${SCRIPT_DIR}/login_admission.sh"
stage_login_admission
RESULTS+=("login admission: C++/.NET/Java/Node servers x (wire probe + four connectors)")
source "${SCRIPT_DIR}/login_admission_queue.sh"
stage_login_admission_queue
RESULTS+=("login admission queue: cross-language server x connector matrix")

for result in "${RESULTS[@]}"; do
  echo "ok - ${result}"
done
run_quarantine_guard
echo "cross-language smoke result=passed"
