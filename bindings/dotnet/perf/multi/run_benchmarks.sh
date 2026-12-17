#!/usr/bin/env bash
set -euo pipefail
trap '' PIPE

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOTNET_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
source "${DOTNET_DIR}/perf/common/report_helpers.sh"
PROJECT="${DOTNET_DIR}/perf/multi/Zlink.BindingBench.Multi/Zlink.BindingBench.Multi.csproj"
PROJECT_DIR="${DOTNET_DIR}/perf/multi/Zlink.BindingBench.Multi"
REPO_DIR="$(cd "${DOTNET_DIR}/../.." && pwd)"
CORE_VERSION_OPTION=""
REUSE_BUILD=0
CLEAN_BUILD=0
SCRIPT_ARGUMENTS=("$@")
for ((argument_index = 0; argument_index < ${#SCRIPT_ARGUMENTS[@]}; ++argument_index)); do
  case "${SCRIPT_ARGUMENTS[argument_index]}" in
    --build-dir|--build-dir=*)
      echo "Error: --build-dir is not supported by the .NET multi perf runner because MSBuild and runtime probing use the fixed project bin/obj layout." >&2
      exit 1
      ;;
    --reuse-build)
      REUSE_BUILD=1
      continue
      ;;
    --clean-build)
      CLEAN_BUILD=1
      continue
      ;;
    --core-version)
      if (( argument_index + 1 >= ${#SCRIPT_ARGUMENTS[@]} )); then
        echo "Error: --core-version requires a version." >&2
        exit 1
      fi
      ((++argument_index))
      requested_core_version="${SCRIPT_ARGUMENTS[argument_index]}"
      ;;
    --core-version=*)
      requested_core_version="${SCRIPT_ARGUMENTS[argument_index]#--core-version=}"
      ;;
    *)
      continue
      ;;
  esac
  if [[ ! "${requested_core_version}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    echo "Error: --core-version must be MAJOR.MINOR.PATCH: ${requested_core_version:-<missing>}" >&2
    exit 1
  fi
  if [[ -n "${CORE_VERSION_OPTION}" && "${CORE_VERSION_OPTION}" != "${requested_core_version}" ]]; then
    echo "Error: --core-version may be specified only once." >&2
    exit 1
  fi
  CORE_VERSION_OPTION="${requested_core_version}"
done

if [[ "${REUSE_BUILD}" -eq 1 && "${CLEAN_BUILD}" -eq 1 ]]; then
  echo "--reuse-build and --clean-build are mutually exclusive." >&2
  exit 1
fi

# Use the current workspace Core by default. An explicit --core-version selects
# the downloaded release package for that version instead.
if [[ -n "${CORE_VERSION_OPTION}" ]]; then
  if [[ -n "${ZLINK_CORE_SOURCE:-}" && "${ZLINK_CORE_SOURCE}" != "release" ]]; then
    echo "Error: --core-version cannot be combined with ZLINK_CORE_SOURCE=${ZLINK_CORE_SOURCE}." >&2
    exit 1
  fi
  export ZLINK_CORE_SOURCE=release
  export ZLINK_CORE_RELEASE_VERSION="${CORE_VERSION_OPTION}"
  export ZLINK_CORE_ALLOW_VERSION_MISMATCH=1
else
  export ZLINK_CORE_SOURCE="${ZLINK_CORE_SOURCE:-local}"
fi
source "${REPO_DIR}/bindings/tools/local_core_runtime.sh"
STREAM_CLIENT="${PERF_STREAM_CLIENT:-${REPO_DIR}/bindings/c/build/perf/perf_stream_client}"
STREAM_BUILD_DIR="${REPO_DIR}/bindings/c/build"
CORE_LIB="${ZLINK_LOCAL_CORE_RUNTIME}"
RESULTS_ROOT="${DOTNET_DIR}/perf/results"
PATTERN="ALL"
TRANSPORTS="${PERF_TRANSPORTS:-tcp,tls,ws,wss}"
DEFAULT_MULTI_MSG_SIZES="64,256,1024,4096,16384,65536"
DEFAULT_MULTI_STREAM_MSG_SIZES="64,256,1024,4096,16384,65536"
MSG_SIZES="${PERF_MSG_SIZES:-}"
STREAM_MSG_SIZES="${PERF_MULTI_STREAM_MSG_SIZES:-${PERF_STREAM_MSG_SIZES:-${DEFAULT_MULTI_STREAM_MSG_SIZES}}}"
CLIENTS="${PERF_MULTI_CLIENTS:-${PERF_CLIENTS:-}}"
EFFECTIVE_DEFAULT_CLIENTS="${PERF_MULTI_DEFAULT_CLIENTS:-${PERF_DEFAULT_CLIENTS:-100}}"
EFFECTIVE_DEFAULT_STREAM_CLIENTS="${PERF_MULTI_DEFAULT_STREAM_CLIENTS:-${PERF_STREAM_DEFAULT_CLIENTS:-100}}"
STREAM_NON_TCP_CLIENTS_MAX="${PERF_STREAM_NON_TCP_CLIENTS_MAX:-${PERF_MULTI_STREAM_NON_TCP_CLIENTS_MAX:-10000}}"
EFFECTIVE_DEFAULT_IO_THREADS="${PERF_MULTI_DEFAULT_IO_THREADS:-${PERF_DEFAULT_IO_THREADS:-4}}"
DURATION="${PERF_MULTI_DURATION_SECONDS:-5}"
LATENCY_DURATION="${PERF_MULTI_LATENCY_DURATION_SECONDS:-}"
PART_COUNT="${PERF_PART_COUNT:-2}"
RUNS="${PERF_RUNS:-1}"
READY_TIMEOUT_MS="${PERF_MULTI_CONNECT_READY_TIMEOUT_MS:-${PERF_CONNECT_READY_TIMEOUT_MS:-10000}}"
SERVER_READY_TIMEOUT_MS="${PERF_MULTI_SERVER_READY_TIMEOUT_MS:-10000}"
SERVER_SHUTDOWN_TIMEOUT_OVERRIDE="${PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS:-}"
SERVER_SHUTDOWN_TIMEOUT_MS="${SERVER_SHUTDOWN_TIMEOUT_OVERRIDE:-5000}"
RESULT_TIMEOUT_SECONDS="${PERF_MULTI_TIMEOUT_SECONDS:-60}"
TIMEOUT_SECONDS_DISPLAY="${PERF_MULTI_TIMEOUT_SECONDS:-${PERF_TIMEOUT_SECONDS:-auto}}"
TRANSPORT_TRANSITION_MS="${PERF_MULTI_TRANSPORT_TRANSITION_MS:-3000}"
PATTERN_TRANSITION_MS="${PERF_MULTI_PATTERN_TRANSITION_MS:-3000}"
RESULTS_TAG=""
CONFIGURATION="${PERF_CONFIGURATION:-Release}"
REPORT=""
OUTPUT_PATH=""
PIN_CPU=0
COMMON_IO_THREADS="${PERF_IO_THREADS:-}"
SERVER_IO_THREADS="${PERF_MULTI_SERVER_IO_THREADS:-${PERF_SERVER_IO_THREADS:-}}"
CLIENT_IO_THREADS="${PERF_MULTI_CLIENT_IO_THREADS:-${PERF_CLIENT_IO_THREADS:-}}"
HWM="${PERF_MULTI_HWM:-${PERF_HWM:-}}"
SNDHWM="${PERF_MULTI_SNDHWM:-${PERF_SNDHWM:-}}"
RCVHWM="${PERF_MULTI_RCVHWM:-${PERF_RCVHWM:-}}"
SNDBUF="${PERF_MULTI_SNDBUF:-${PERF_SNDBUF:-}}"
RCVBUF="${PERF_MULTI_RCVBUF:-${PERF_RCVBUF:-}}"
SNDTIMEO_MS="${PERF_MULTI_SNDTIMEO_MS:-${PERF_SNDTIMEO_MS:-200}}"
RCVTIMEO_MS="${PERF_MULTI_RCVTIMEO_MS:-${PERF_RCVTIMEO_MS:-200}}"
CONNECT_CONCURRENCY="${PERF_MULTI_CONNECT_CONCURRENCY:-${PERF_CONNECT_CONCURRENCY:-}}"
MONITOR_HWM="${PERF_MULTI_MONITOR_HWM_BYTES:-${PERF_MONITOR_HWM_BYTES:-4096000}}"
SERVER_BIND_PORT="${PERF_MULTI_SERVER_BIND_PORT:-${PERF_SERVER_BIND_PORT:-0}}"
CTX_AUTO_HWM_ENABLE="${PERF_CTX_AUTO_HWM_ENABLE:-1}"
CTX_AUTO_HWM_PROFILE="${PERF_MULTI_CTX_AUTO_HWM_PROFILE:-${PERF_CTX_AUTO_HWM_PROFILE:-balanced}}"
ALLOW_MANUAL_SOCKET_OVERRIDES="${PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES:-${PERF_ALLOW_MANUAL_SOCKET_OVERRIDES:-0}}"
SECONDS=0
SHOW_TOTAL_TIME=0

format_elapsed() {
  local total_sec="${1:-0}"
  local hours=$(( total_sec / 3600 ))
  local minutes=$(( (total_sec % 3600) / 60 ))
  local seconds=$(( total_sec % 60 ))
  if (( hours > 0 )); then
    printf "%dh %dm %ds" "${hours}" "${minutes}" "${seconds}"
  elif (( minutes > 0 )); then
    printf "%dm %ds" "${minutes}" "${seconds}"
  else
    printf "%ds" "${seconds}"
  fi
}

print_total_time() {
  if [[ "${SHOW_TOTAL_TIME}" -ne 1 ]]; then
    return
  fi
  if [[ "${PERF_SUPPRESS_TOTAL_TIME:-0}" == "1" ]]; then
    return
  fi
  local status="${1:-0}"
  local elapsed="${SECONDS}"
  echo "Total benchmark time: $(format_elapsed "${elapsed}") (${elapsed}s, exit=${status})"
}
trap 'print_total_time $?' EXIT

prune_report_dir() {
  local report_dir="$1"
  local max_files="${2:-100}"
  python3 - "${report_dir}" "${max_files}" "${REPORT_PREFIX}" <<'PY'
import pathlib
import sys

report_dir = pathlib.Path(sys.argv[1])
max_files = int(sys.argv[2])
if max_files <= 0 or not report_dir.exists():
    raise SystemExit(0)

files = sorted(
    [p for p in report_dir.iterdir() if p.is_file() and p.name.startswith(sys.argv[3])],
    key=lambda p: p.name,
)
overflow = len(files) - max_files
for path in files[:max(0, overflow)]:
    try:
        path.unlink()
    except FileNotFoundError:
        pass
PY
}

resolve_perf_binary() {
  local project_dir="$1"
  local assembly_name="$2"
  local binary_path="${project_dir}/bin/${CONFIGURATION}/net8.0/${assembly_name}"
  local dll_path="${project_dir}/bin/${CONFIGURATION}/net8.0/${assembly_name}.dll"
  if [[ -x "${binary_path}" ]]; then
    printf '%s' "${binary_path}"
    return 0
  fi
  if [[ -f "${dll_path}" ]]; then
    printf 'dotnet %q' "${dll_path}"
    return 0
  fi
  return 1
}

usage() {
  cat <<'USAGE'
Usage: perf/multi/run_benchmarks.sh [options]

Run .NET multi-socket benchmark patterns.

Options:
  -h, --help            Show this help.
  --pattern NAME        Pattern list (comma-separated) or ALL. Accepted names:
                        DEALER_DEALER, DEALER_ROUTER, DEALER_ROUTER_SENDSEND,
                        DEALER_ROUTER_REQREP, ROUTER_ROUTER,
                        ROUTER_ROUTER_SENDSEND, ROUTER_ROUTER_REQREP, PUBSUB,
                        STREAM.
  --duration N          Active duration seconds (default: 5).
  --latency-duration N  Latency seconds (positive integer; default: --duration).
  --part-count N        Application frame count per measured message (1 or 2; default: 2).
  --msg-sizes LIST      Message size list.
  --transports LIST     Transport list override (default: tcp,tls,ws,wss).
  --clients N           Client socket count (default: 100).
  --runs N              Iterations per configuration (default: 1).
  --build-dir PATH      Unsupported: .NET perf uses fixed project bin/obj paths.
  --reuse-build         Reuse existing Release perf/STREAM outputs; skip builds.
  --clean-build         Remove fixed project bin/obj, then build current sources.
  --output PATH         Tee report output to PATH.
  --pin-cpu             Pin benchmark processes to CPU 1 on Linux.
  --io-threads N        Set both server/client io threads.
  --server-io-threads N Server io threads override.
  --client-io-threads N Client io threads override.
  --hwm N               Debug-only manual HWM override.
  --send-hwm N          Send HWM override.
  --recv-hwm N          Receive HWM override.
  --buf SIZE            Send/receive buffer override.
  --sndbuf SIZE         Send buffer override.
  --rcvbuf SIZE         Receive buffer override.
  --sndtimeo N          Send timeout ms.
  --rcvtimeo N          Receive timeout ms.
  --send-timeout-ms N   Alias of --sndtimeo.
  --recv-timeout-ms N   Alias of --rcvtimeo.
  --connect-concurrency N Client connect concurrency.
  --transport-transition-ms N Transport cooldown.
  --pattern-transition-ms N Pattern cooldown.
  --server-ready-timeout-ms N Server ready timeout.
  --connect-ready-timeout-ms N Client connect-ready timeout.
  --monitor-hwm-bytes BYTES
                        Override PERF_MULTI_MONITOR_HWM_BYTES (default: 4096000).
  --server-shutdown-timeout-ms N Server shutdown timeout.
  --server-bind-port N  Fixed bind port (0=auto).
  --auto-hwm-profile NAME Auto-HWM profile: compact, low_latency, balanced, throughput (default: balanced).
  --results-dir PATH    Override result root directory.
  --results-tag NAME    Optional report suffix tag.
  --core-version VERSION Download and use the specified released Core version.

Notes:
  - result is saved under results/multi/report/ as
    perf_dotnet_multi_<platform>_YYYYMMDD_HHMMSS[_<tag>].txt.
  - by default the current workspace Core (core/build) is used; pass --core-version
    to fetch and use a released Core runtime instead.
USAGE
}

ensure_build_output() {
  if [[ "${CLEAN_BUILD}" -eq 1 ]]; then
    rm -rf "${PROJECT_DIR}/bin" "${PROJECT_DIR}/obj"
  fi
  if [[ "${REUSE_BUILD}" -eq 1 ]]; then
    return
  fi

  dotnet build "${PROJECT}" -c "${CONFIGURATION}" -m:1 >/dev/null
}

validate_reuse_outputs() {
  if [[ "${REUSE_BUILD}" -ne 1 ]]; then
    return
  fi

  if ! resolve_perf_binary "${PROJECT_DIR}" "Zlink.BindingBench.Multi" >/dev/null; then
    echo "Error: --reuse-build requested but .NET multi ${CONFIGURATION} perf output is missing under ${PROJECT_DIR}/bin/${CONFIGURATION}/net8.0." >&2
    echo "Run without --reuse-build to build the fixed project output." >&2
    exit 1
  fi

  if [[ ",${PATTERN}," == *,STREAM,* && ! -x "${STREAM_CLIENT}" ]]; then
    echo "Error: --reuse-build requested but the shared STREAM client is missing or not executable: ${STREAM_CLIENT}" >&2
    echo "Run without --reuse-build to build the shared STREAM client." >&2
    exit 1
  fi
}

prepare_core_runtime() {
  if [[ ! -f "${CORE_LIB}" ]]; then
    echo "core runtime not found: ${CORE_LIB}" >&2
    echo "Build core/build before running dotnet perf." >&2
    exit 1
  fi
  # An external symlinked build is owned and validated by its source tree;
  # this worktree's source mtimes cannot establish whether it is stale.
  if [[ "${ZLINK_CORE_RELEASE_MODE}" -eq 0 && ! -L "${REPO_DIR}/core/build" ]] && \
      find "${REPO_DIR}/core/include" "${REPO_DIR}/core/src" \
      -type f \( -name '*.h' -o -name '*.hpp' -o -name '*.c' -o -name '*.cc' -o -name '*.cpp' \) \
      -newer "${CORE_LIB}" -print -quit | grep -q .; then
    echo "core runtime is older than core source: ${CORE_LIB}" >&2
    echo "Run: cmake --build core/build" >&2
    exit 1
  fi
  echo "Perf runtime libzlink: ${CORE_LIB}"
  export ZLINK_LIBRARY_PATH="${CORE_LIB}"
  zlink_sync_linux_native_dirs_by_find "${PROJECT_DIR}/bin" '*linux-x64/native'
}

ensure_stream_client() {
  if [[ -x "${STREAM_CLIENT}" ]]; then
    return
  fi

  if [[ "${REUSE_BUILD}" -eq 1 ]]; then
    echo "Error: --reuse-build requested but the shared STREAM client is missing or not executable: ${STREAM_CLIENT}" >&2
    exit 1
  fi

  cmake -S "${REPO_DIR}/bindings/c" -B "${STREAM_BUILD_DIR}" \
    -DCMAKE_BUILD_TYPE=Release \
    -DENABLE_LTO=OFF -DZLINK_C_BUILD_BENCHMARKS=ON >/dev/null
  cmake --build "${STREAM_BUILD_DIR}" --target perf_stream_client >/dev/null
}

normalize_platform() {
  case "$(uname -s)" in
    Linux*) printf 'linux' ;;
    Darwin*) printf 'macos' ;;
    MINGW*|MSYS*|CYGWIN*) printf 'windows' ;;
    *) uname -s | tr '[:upper:]' '[:lower:]' ;;
  esac
}

print_line() {
  local line="${1:-}"
  if [[ -n "${OUTPUT_PATH}" ]]; then
    printf '%s\n' "${line}" | tee -a "${REPORT}" "${OUTPUT_PATH}"
  else
    printf '%s\n' "${line}" | tee -a "${REPORT}"
  fi
}

# ITEM 1: byte-identical META block, mirroring the C multi engine
# (bindings/c/perf/run_comparison.py build_meta_items/print_meta_lines).
# Emits the same META,<key>,<value> lines and trailing blank line so the
# dotnet multi report head matches the C multi reference report exactly.
print_meta_block() {
  local meta_clients="${1:-}"
  local os_label cpu_label cores build_label commit_sha ts load_avg
  os_label="$(python3 -c 'import platform;s=platform.system();r=platform.release();print(f"{s} {r}" if s and r else platform.platform())')"
  cpu_label="$(python3 - <<'PY'
import platform, subprocess
def cpu():
    try:
        if platform.system() == "Linux":
            with open("/proc/cpuinfo", "r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    if line.lower().startswith("model name"):
                        p = line.split(":", 1)
                        if len(p) == 2 and p[1].strip():
                            return p[1].strip()
        elif platform.system() == "Darwin":
            o = subprocess.check_output(["sysctl","-n","machdep.cpu.brand_string"],text=True,stderr=subprocess.DEVNULL).strip()
            if o:
                return o
        c = platform.processor().strip()
        if c:
            return c
    except Exception:
        pass
    return "unknown"
print(cpu())
PY
)"
  cores="$(python3 -c 'import os;print(os.cpu_count() or 0)')"
  build_label="Release"
  commit_sha="$(git -C "${REPO_DIR}" rev-parse --short HEAD 2>/dev/null || echo unknown)"
  ts="$(python3 -c 'import datetime;print(datetime.datetime.now().astimezone().isoformat(timespec="seconds"))')"
  load_avg="$(python3 -c 'import os;v=os.getloadavg();print(" ".join(f"{x:.2f}" for x in v))' 2>/dev/null || echo "")"
  print_line "META,os,${os_label}"
  print_line "META,cpu,${cpu_label}"
  print_line "META,cores,${cores}"
  print_line "META,build,${build_label}"
  print_line "META,commit,${commit_sha}"
  print_line "META,timestamp,${ts}"
  if [[ -n "${load_avg}" ]]; then
    print_line "META,load_avg,${load_avg}"
  fi
  print_line "META,runs,${RUNS}"
  if [[ -n "${meta_clients}" ]]; then
    print_line "META,clients,${meta_clients}"
  fi
  print_line ""
}

sleep_ms() {
  local ms="${1:-0}"
  sleep "$(printf '%d.%03d' "$(( ms / 1000 ))" "$(( ms % 1000 ))")"
}

validate_uint() {
  local label="${1:-value}"
  local value="${2:-}"
  if [[ ! "${value}" =~ ^[0-9]+$ || "${value}" -lt 1 ]]; then
    echo "${label} must be a positive integer." >&2
    exit 1
  fi
}

validate_nonnegative_uint() {
  local label="${1:-value}"
  local value="${2:-}"
  if [[ ! "${value}" =~ ^[0-9]+$ ]]; then
    echo "${label} must be a non-negative integer." >&2
    exit 1
  fi
}

validate_byte_size_token() {
  local label="${1:-value}"
  local value="${2:-}"
  if [[ -n "${value}" && ! "${value}" =~ ^[0-9]+([bBkKmMgG])?$ ]]; then
    echo "${label} must be a byte size token such as 64b, 1k, or 64k." >&2
    exit 1
  fi
}

require_arg() {
  local option="${1:-option}"
  local value="${2:-}"
  if [[ -z "${value}" || "${value}" == --* ]]; then
    echo "Error: ${option} requires a value." >&2
    exit 1
  fi
}

normalize_multi_pattern_csv() {
  local raw="${1:-}"

  python3 - "${raw}" <<'PY'
import sys

raw = sys.argv[1].upper()
allowed = {
    "DEALER_DEALER",
    "DEALER_ROUTER",
    "DEALER_ROUTER_SENDSEND",
    "DEALER_ROUTER_REQREP",
    "ROUTER_ROUTER",
    "ROUTER_ROUTER_SENDSEND",
    "ROUTER_ROUTER_REQREP",
    "PUBSUB",
    "STREAM",
}

if raw == "ALL":
    print(
        "DEALER_DEALER,DEALER_ROUTER_SENDSEND,ROUTER_ROUTER_SENDSEND,"
        "DEALER_ROUTER_REQREP,ROUTER_ROUTER_REQREP,PUBSUB,STREAM"
    )
    raise SystemExit(0)

items = []
for token in raw.split(","):
    value = token.strip()
    if not value:
        continue
    if value == "STREAMS":
        value = "STREAM"
    if value not in allowed:
        raise SystemExit(f"unsupported multi pattern: {value}")
    items.append(value)

if not items:
    raise SystemExit("no valid multi pattern specified")

print(",".join(items))
PY
}

effective_msg_sizes_display() {
  local patterns_csv="${1:-}"
  local explicit_sizes="${2:-}"
  if [[ -n "${explicit_sizes}" ]]; then
    printf '%s' "${explicit_sizes}"
    return
  fi

  python3 - "${patterns_csv}" "${STREAM_MSG_SIZES:-${DEFAULT_MULTI_STREAM_MSG_SIZES}}" <<'PY'
import sys

patterns = [item.strip() for item in sys.argv[1].split(",") if item.strip()]
stream_sizes = [int(item.strip()) for item in sys.argv[2].split(",") if item.strip()]
sizes = set()
for pattern in patterns:
    if pattern == "STREAM":
        sizes.update(stream_sizes)
    else:
        sizes.update([64, 256, 1024, 4096, 16384, 65536])
print(",".join(str(v) for v in sorted(sizes)))
PY
}

effective_clients_display() {
  local patterns_csv="${1:-}"
  local explicit_clients="${2:-}"
  if [[ -n "${explicit_clients}" ]]; then
    printf '%s' "${explicit_clients}"
    return
  fi

  python3 - "${patterns_csv}" "${EFFECTIVE_DEFAULT_CLIENTS}" "${EFFECTIVE_DEFAULT_STREAM_CLIENTS}" <<'PY'
import sys

patterns = [item.strip() for item in sys.argv[1].split(",") if item.strip()]
default_clients = sys.argv[2]
default_stream_clients = sys.argv[3]
if patterns and all(item == "STREAM" for item in patterns):
    print(default_stream_clients)
elif any(item == "STREAM" for item in patterns):
    print(f"{default_clients} (stream={default_stream_clients})")
else:
    print(default_clients)
PY
}

default_msg_sizes_for_pattern() {
  local pattern="${1:-}"
  if [[ "${pattern}" == "STREAM" ]]; then
    printf '%s' "${STREAM_MSG_SIZES:-${DEFAULT_MULTI_STREAM_MSG_SIZES}}"
  else
    printf '%s' "64,256,1024,4096,16384,65536"
  fi
}

msg_sizes_for_pattern() {
  local pattern="${1:-}"
  local configured_sizes="${2:-}"
  if [[ -z "${configured_sizes}" ]]; then
    default_msg_sizes_for_pattern "${pattern}"
    return
  fi
  if [[ "${pattern}" != "STREAM" ]]; then
    printf '%s' "${configured_sizes}"
    return
  fi

  python3 - "${configured_sizes}" "${STREAM_MSG_SIZES:-${DEFAULT_MULTI_STREAM_MSG_SIZES}}" <<'PY'
import sys

allowed = {item.strip() for item in sys.argv[2].split(",") if item.strip()}
items = []
for raw in sys.argv[1].split(","):
    value = raw.strip()
    if value in allowed and value not in items:
        items.append(value)
if not items:
    items = [item.strip() for item in sys.argv[2].split(",") if item.strip()]
print(",".join(items))
PY
}

default_clients_for_pattern() {
  local pattern="${1:-}"
  if [[ "${pattern}" == "STREAM" ]]; then
    printf '%s' "${EFFECTIVE_DEFAULT_STREAM_CLIENTS}"
  else
    printf '%s' "${EFFECTIVE_DEFAULT_CLIENTS}"
  fi
}

effective_clients_for_transport() {
  local pattern="${1:-}"
  local transport="${2:-}"
  local requested="${3:-}"
  if [[ "${pattern}" == "STREAM" && "${transport}" != "tcp" \
        && "${requested}" =~ ^[0-9]+$ \
        && "${STREAM_NON_TCP_CLIENTS_MAX}" =~ ^[0-9]+$ \
        && "${requested}" -gt "${STREAM_NON_TCP_CLIENTS_MAX}" ]]; then
    printf '%s' "${STREAM_NON_TCP_CLIENTS_MAX}"
  else
    printf '%s' "${requested}"
  fi
}

pattern_uses_control_pipe() {
  local pattern="${1:-}"
  case "${pattern}" in
    # PERF_MULTI_TEST_POLICY.md:380,383 - the request/reply server shuts down
    # on the runner stdin STOP, so it needs a control pipe like the C server.
    # PERF_POLICY.md:138-143 - the handshake contract is the C one, and the C
    # runner gives every multi server a stdin pipe it closes with STOP
    # (bindings/c/perf/run_comparison.py stop_server). The routed one-way
    # (relay) server is the same C relay server that shuts down from its stdin
    # watcher (perf_multi_relay_server.hpp:667-677), so it needs the pipe too;
    # without it the .NET relay server was killed by SIGTERM.
    DEALER_DEALER|PUBSUB|STREAM|DEALER_ROUTER_REQREP|ROUTER_ROUTER_REQREP|DEALER_ROUTER|DEALER_ROUTER_SENDSEND|ROUTER_ROUTER|ROUTER_ROUTER_SENDSEND)
      return 0
      ;;
    *)
      return 1
      ;;
  esac
}

wait_for_ready_endpoint() {
  local log_path="$1"
  local timeout_ms="${2:-${SERVER_READY_TIMEOUT_MS}}"
  python3 - "${log_path}" "${timeout_ms}" <<'PY'
import pathlib
import sys
import time

path = pathlib.Path(sys.argv[1])
deadline = time.time() + max(0, int(sys.argv[2])) / 1000.0
while time.time() < deadline:
    if path.exists():
        text = path.read_text(encoding="utf-8", errors="replace")
        for line in text.splitlines():
            if line.startswith("READY,"):
                print(line.split(",", 1)[1].strip())
                raise SystemExit(0)
            if "multi_server_error:" in line:
                raise SystemExit(1)
    time.sleep(0.05)
raise SystemExit(1)
PY
}

wait_for_client_ready_line() {
  local log_path="$1"
  local timeout_ms="${2:-${READY_TIMEOUT_MS}}"
  python3 - "${log_path}" "${timeout_ms}" <<'PY'
import pathlib
import sys
import time

path = pathlib.Path(sys.argv[1])
deadline = time.time() + max(0, int(sys.argv[2])) / 1000.0
while time.time() < deadline:
    if path.exists():
        text = path.read_text(encoding="utf-8", errors="replace")
        if "CLIENT_READY," in text:
            raise SystemExit(0)
        if "multi_client_error:" in text:
            raise SystemExit(1)
    time.sleep(0.05)
raise SystemExit(1)
PY
}

wait_for_client_done_line() {
  local log_path="$1"
  local expected_size="$2"
  local timeout_ms="${3:-${RESULT_TIMEOUT_SECONDS}000}"
  python3 - "${log_path}" "${expected_size}" "${timeout_ms}" <<'PYDONE'
import pathlib
import sys
import time

path = pathlib.Path(sys.argv[1])
expected = "CLIENT_DONE,{}".format(sys.argv[2].strip())
deadline = time.time() + max(0, int(sys.argv[3])) / 1000.0
while time.time() < deadline:
    if path.exists():
        text = path.read_text(encoding="utf-8", errors="replace")
        for raw in text.splitlines():
            if raw.strip() == expected:
                raise SystemExit(0)
        if "multi_client_error:" in text:
            raise SystemExit(1)
    time.sleep(0.05)
raise SystemExit(1)
PYDONE
}

wait_for_exact_control_token() {
  local log_path="$1"
  local token_prefix="$2"
  local expected_size="$3"
  local timeout_ms="$4"
  python3 - "${log_path}" "${token_prefix}" "${expected_size}" "${timeout_ms}" <<'PY'
import pathlib
import sys
import time

path = pathlib.Path(sys.argv[1])
prefix = sys.argv[2]
expected = f"{prefix},{sys.argv[3]}"
deadline = time.time() + max(0, int(sys.argv[4])) / 1000.0
position = 0
while time.time() < deadline:
    if path.exists():
        with path.open(encoding="utf-8", errors="replace") as handle:
            handle.seek(position)
            for raw in handle:
                line = raw.strip()
                if line.startswith(f"{prefix},"):
                    raise SystemExit(0 if line == expected else 2)
                if "multi_server_error:" in line or "multi_client_error:" in line:
                    raise SystemExit(1)
            position = handle.tell()
    time.sleep(0.05)
raise SystemExit(1)
PY
}

wait_for_phase_token() {
  local log_path="$1"
  local expected="$2"
  local timeout_ms="$3"
  python3 - "${log_path}" "${expected}" "${timeout_ms}" <<'PY'
import pathlib
import sys
import time

path = pathlib.Path(sys.argv[1])
expected = sys.argv[2]
deadline = time.monotonic() + max(0, int(sys.argv[3])) / 1000.0
while time.monotonic() < deadline:
    if path.exists():
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            if line == expected or line.startswith(expected + ","):
                if expected.startswith(("PHASE_DONE,", "PHASE_CATCHUP,")) \
                        and line != expected:
                    continue
                if expected.startswith(("PHASE_DRAINED,", "PHASE_COMPLETE,")):
                    count = line[len(expected) + 1:]
                    if (not count.isascii() or not count.isdecimal()
                            or int(count) > (1 << 64) - 1
                            or (expected.startswith("PHASE_DRAINED,")
                                and int(count) == 0)):
                        continue
                print(line)
                raise SystemExit(0)
            if "multi_server_error:" in line or "multi_client_error:" in line:
                raise SystemExit(1)
    time.sleep(0.02)
raise SystemExit(1)
PY
}

forward_one_way_phases() {
  local phase_line
  local phase_timeout_ms=$(( CASE_TIMEOUT_SECONDS * 1000 ))
  if [[ "${pattern}" == "PUBSUB" ]]; then
    if [[ -z "${PERF_MULTI_TIMEOUT_SECONDS:-}" ]]; then
      # PERF_MULTI_TEST_POLICY.md §5.1: allow a 60s drain plus control forwarding.
      phase_timeout_ms=$(( (DURATION + 2 * LATENCY_DURATION + 75) * 1000 ))
    fi
    phase_line="$(wait_for_phase_token "${server_log}" "PHASE_DONE,${size},1" "${phase_timeout_ms}")" || return 1
    write_control_line "${client_control_fd}" '%s\n' "${phase_line}"
  fi

  if [[ "${pattern}" == "PUBSUB" ]]; then
    phase_line="$(wait_for_phase_token "${client_log}" "PHASE_DRAINED,${size}" "${phase_timeout_ms}")" || return 1
    write_control_line "${server_control_fd}" 'PHASE_PACED,%s,%s\n' "${size}" "${phase_line##*,}"
    if phase_line="$(wait_for_phase_token "${client_log}" "PHASE_CATCHUP,${size}" "$(( LATENCY_DURATION * 1000 ))")"; then
      write_control_line "${server_control_fd}" '%s\n' "${phase_line}"
    fi
    phase_line="$(wait_for_phase_token "${server_log}" "PHASE_DONE,${size},3" "${phase_timeout_ms}")" || return 1
    write_control_line "${client_control_fd}" '%s\n' "${phase_line}"
    phase_line="$(wait_for_phase_token "${client_log}" "PHASE_COMPLETE,${size}" "${phase_timeout_ms}")" || return 1
    write_control_line "${server_control_fd}" '%s\n' "${phase_line}"
    wait_for_phase_token "${server_log}" "BENCH_DIAG,PUBSUB,${size}" "${phase_timeout_ms}" >/dev/null || return 1
  else
    phase_line="$(wait_for_phase_token "${server_log}" "PHASE_DRAINED,${size}" "${phase_timeout_ms}")" || return 1
    write_control_line "${client_control_fd}" 'PHASE_PACED,%s,%s\n' "${size}" "${phase_line##*,}"
    phase_line="$(wait_for_phase_token "${server_log}" "PHASE_COMPLETE,${size}" "${phase_timeout_ms}")" || return 1
    write_control_line "${client_control_fd}" '%s\n' "${phase_line}"
  fi
  wait_for_client_done_line "${client_log}" "${size}" "${phase_timeout_ms}"
}

wait_for_results_from_logs() {
  local primary_log="${1:-}"
  local secondary_log="${2:-}"
  local pattern="${3:-}"
  local transport="${4:-}"
  local size="${5:-}"
  local timeout_seconds="${6:-${RESULT_TIMEOUT_SECONDS}}"
  local deadline=$((SECONDS + timeout_seconds))
  local extracted=""

  while (( SECONDS < deadline )); do
    if extracted="$(
      extract_results_from_logs \
        "${primary_log}" "${secondary_log}" "${pattern}" "${transport}" "${size}" \
        2>/dev/null
    )"; then
      printf '%s\n' "${extracted}"
      return 0
    fi
    sleep 0.1
  done
  return 1
}

wait_for_pid() {
  local pid="$1"
  local timeout_seconds="$2"
  local deadline=$((SECONDS + timeout_seconds))
  while kill -0 "${pid}" 2>/dev/null; do
    if (( SECONDS >= deadline )); then
      return 1
    fi
    sleep 0.1
  done
  return 0
}

terminate_pid() {
  local pid="$1"
  if ! kill -0 "${pid}" 2>/dev/null; then
    return 0
  fi
  kill "${pid}" 2>/dev/null || true
  if wait_for_pid "${pid}" 2; then
    return 0
  fi
  kill -9 "${pid}" 2>/dev/null || true
  wait "${pid}" 2>/dev/null || true
}

wait_for_pid_exit_zero() {
  local pid="$1"
  local timeout_seconds="$2"
  local label="${3:-process}"
  if ! wait_for_pid "${pid}" "${timeout_seconds}"; then
    echo "${label} did not exit within ${timeout_seconds}s" >&2
    terminate_pid "${pid}"
    return 124
  fi

  local rc=0
  wait "${pid}" 2>/dev/null || rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    echo "${label} exited with status ${rc}" >&2
    return "${rc}"
  fi
  return 0
}

terminate_running_pid_or_fail_if_exited() {
  local pid="$1"
  local timeout_seconds="$2"
  local label="${3:-process}"
  if ! wait_for_pid "${pid}" "${timeout_seconds}"; then
    terminate_pid "${pid}"
    return 0
  fi

  local rc=0
  wait "${pid}" 2>/dev/null || rc=$?
  if [[ "${rc}" -ne 0 ]]; then
    echo "${label} exited with status ${rc}" >&2
    return "${rc}"
  fi
  return 0
}

shutdown_timeout_seconds() {
  local millis="${1:-${SERVER_SHUTDOWN_TIMEOUT_MS}}"
  printf '%s' "$(( (10#${millis} + 999) / 1000 ))"
}

try_write_control_line() {
  local fd="$1"
  shift
  if [[ -n "${PERF_MULTI_CONTROL_FILE:-}" ]]; then
    printf "$@" > "${PERF_MULTI_CONTROL_FILE}" 2>/dev/null
    return $?
  fi
  printf "$@" >&${fd} 2>/dev/null
}

write_control_line() {
  try_write_control_line "$@" || true
}

extract_results_from_logs() {
  local primary_log="${1:-}"
  local secondary_log="${2:-}"
  local pattern="${3:-}"
  local transport="${4:-}"
  local size="${5:-}"

  python3 - "${primary_log}" "${secondary_log}" "${pattern}" "${transport}" "${size}" <<'PY'
import csv
import math
import sys
from pathlib import Path

primary = Path(sys.argv[1])
secondary = Path(sys.argv[2])
expected = sys.argv[3]
transport = sys.argv[4]
size = sys.argv[5]
required = ["throughput", "bandwidth", "latency", "latency_p95", "latency_p99"]
merged = {}

for path in (primary, secondary):
    if not path.exists():
        continue
    with path.open(encoding="utf-8", errors="replace") as handle:
        reader = csv.reader(handle)
        for row in reader:
            if len(row) != 7 or row[0] != "RESULT" or row[1] not in {"dotnet", "current"}:
                continue
            if row[2] != expected or row[3] != transport or row[4] != size:
                continue
            metric = row[5]
            if metric in required:
                row[1] = "dotnet"
                row[2] = expected
                merged[metric] = row

missing = [metric for metric in required if metric not in merged]
if missing:
    raise SystemExit("missing required metrics: " + ",".join(missing))

values = {}
for metric in required:
    if (expected == "PUBSUB" and metric.startswith("latency")
            and merged[metric][6].startswith("invalid:")):
        values[metric] = merged[metric][6]
        continue
    try:
        values[metric] = float(merged[metric][6])
    except ValueError as error:
        raise SystemExit(f"invalid metric {metric}: {merged[metric][6]}") from error
    if not math.isfinite(values[metric]):
        raise SystemExit(f"non-finite metric {metric}: {merged[metric][6]}")
if values["throughput"] <= 0 or values["bandwidth"] <= 0:
    raise SystemExit("throughput and bandwidth must be positive")
for metric in ("latency", "latency_p95", "latency_p99"):
    if isinstance(values[metric], float) and values[metric] < 0:
        raise SystemExit(f"latency metric must not be negative: {metric}")

for metric in required:
    print(",".join(merged[metric]))
PY
}

emit_result_row() {
  local metrics_file="${1:-}"
  local pattern="${2:-}"

  if [[ ! -s "${metrics_file}" ]]; then
    return
  fi

  python3 - "${metrics_file}" "${pattern}" <<'PY'
import csv
import sys

pattern = sys.argv[2].upper()
echo_patterns = {
    "DEALER_ROUTER",
    "DEALER_ROUTER_SENDSEND",
    "DEALER_ROUTER_REQREP",
    "ROUTER_ROUTER",
    "ROUTER_ROUTER_SENDSEND",
    "ROUTER_ROUTER_REQREP",
    "STREAM",
}
metrics = {}
size = ""
with open(sys.argv[1], encoding="utf-8") as handle:
    reader = csv.reader(handle)
    for row in reader:
        if len(row) != 7 or row[0] != "RESULT":
            continue
        size = row[4]
        metrics[row[5]] = row[6]

throughput_unit = "Kops/s" if pattern in echo_patterns else "Kmsg/s"
throughput = float(metrics["throughput"]) / 1000.0
bandwidth = float(metrics["bandwidth"])
def latency_cell(value):
    return f"{float(value):>9.3f} ms" if not value.startswith("invalid:") else value

latency_ms = latency_cell(metrics["latency"])
latency_p95_ms = latency_cell(metrics["latency_p95"])
latency_p99_ms = latency_cell(metrics["latency_p99"])
throughput_text = f"{throughput:8.3f} {throughput_unit}"
print(
    f"      | {size + 'B':<8} | {throughput_text:>16} | {bandwidth:>10.3f} MB/s |"
    f" {latency_ms:>12} | {latency_p95_ms:>12} | {latency_p99_ms:>12} |"
)
PY
}

emit_failure_row() {
  local size="${1:-}"
  print_line "      | ${size}B      | FAIL               | FAIL           | FAIL          | FAIL          | FAIL          |"
}

extract_unsupported_line() {
  local pattern="${1:-}"
  local transport="${2:-}"
  shift 2

  python3 - "${pattern}" "${transport}" "$@" <<'PY'
import pathlib
import sys

expected = sys.argv[1]
transport = sys.argv[2]
needles = {
    f"UNSUPPORTED,dotnet,{expected},{transport}",
}
canonical = f"UNSUPPORTED,dotnet,{expected},{transport}"

for raw_path in sys.argv[3:]:
    path = pathlib.Path(raw_path)
    if not path.exists():
        continue
    text = path.read_text(encoding="utf-8", errors="replace")
    for line in text.splitlines():
        if line.strip() in needles:
            print(canonical)
            raise SystemExit(0)
    if transport in {"tcp", "tls", "ws", "wss", "ipc"}:
        lowered = text.lower()
        if "errno 98" in lowered or "address already in use" in lowered:
            raise SystemExit(1)
        if ("permission denied" in lowered
                or "operation not permitted" in lowered
                or "zlinkconnectexception" in lowered
                or "errno 1" in lowered
                or "errno 13" in lowered):
            print(canonical)
            raise SystemExit(0)

raise SystemExit(1)
PY
}

emit_auto_hwm_detail_table() {
  local pattern_name="${1:-}"
  shift || true

  python3 - "${pattern_name}" "$@" <<'PY'
import pathlib
import sys

def normalize_pattern(name):
    return (name or "").strip().upper()


def parse_int(value, default=0):
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return default


def bytes_to_kb(value):
    parsed = parse_int(value, -1)
    return "" if parsed < 0 else str(parsed // 1024)


def parse_detail_line(line):
    stripped = (line or "").strip()
    if not stripped.startswith("AUTO_HWM_DETAIL,"):
        return None
    fields = {}
    for item in stripped.split(",")[1:]:
        if "=" not in item:
            continue
        key, value = item.split("=", 1)
        fields[key.strip()] = value.strip()
    return fields


def cell_widths(rows, columns):
    widths = []
    for header, key in columns:
        width = len(header)
        for row in rows:
            width = max(width, len(str(row.get(key, "?"))))
        widths.append(width)
    return widths


def emit_markdown_table(indent, columns, rows):
    widths = cell_widths(rows, columns)
    header_cells = [
        f" {header:<{widths[index]}} "
        for index, (header, _key) in enumerate(columns)
    ]
    sep_cells = ["-" * (width + 2) for width in widths]
    print(f"{indent}|" + "|".join(header_cells) + "|")
    print(f"{indent}|" + "|".join(sep_cells) + "|")
    for row in rows:
        cells = [
            f" {str(row.get(key, '?')):<{widths[index]}} "
            for index, (_header, key) in enumerate(columns)
        ]
        print(f"{indent}|" + "|".join(cells) + "|")


def select_rows(rows):
    selected = {}
    for row in rows:
        key = (
            row.get("msg_size", ""),
            row.get("component", ""),
            row.get("socket_type", ""),
            row.get("unit_budget_bytes", ""),
        )
        selected[key] = row
    return list(selected.values())


pattern = normalize_pattern(sys.argv[1])
seen = set()
rows = []
for raw_path in sys.argv[2:]:
    path = pathlib.Path(raw_path)
    if not path.exists():
        continue
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        fields = parse_detail_line(line)
        if not fields or normalize_pattern(fields.get("pattern", "")) != pattern:
            continue
        key = (
            fields.get("pattern", ""),
            fields.get("transport", ""),
            fields.get("component", ""),
            fields.get("label", ""),
            fields.get("msg_size", ""),
            fields.get("source", ""),
            fields.get("role", ""),
            fields.get("scope", ""),
            fields.get("sndhwm", ""),
            fields.get("rcvhwm", ""),
            fields.get("effective_sndbuf", ""),
            fields.get("effective_rcvbuf", ""),
            fields.get("socket_message_slots", ""),
            fields.get("unit_budget_bytes", ""),
        )
        if key in seen:
            continue
        seen.add(key)
        rows.append(fields)

if not rows:
    raise SystemExit(0)

rows = [
    row for row in rows
    if row.get("msg_size", "") and row.get("msg_size", "") != "0"
]
if not rows:
    raise SystemExit(0)
rows.sort(
    key=lambda row: (
        parse_int(row.get("msg_size", ""), 0),
        row.get("component", ""),
        row.get("socket_type", ""),
    )
)
display_rows = []
seen_display = set()
for fields in select_rows(rows):
    display = dict(fields)
    display["type"] = fields.get("socket_type", "")
    msg_size = fields.get("msg_size", "")
    display["msg_size_display"] = msg_size if msg_size and msg_size != "0" else "?"
    display["unit_budget_kb"] = bytes_to_kb(fields.get("unit_budget_bytes", ""))
    display["effective_sndbuf_kb"] = bytes_to_kb(fields.get("effective_sndbuf", ""))
    display["effective_rcvbuf_kb"] = bytes_to_kb(fields.get("effective_rcvbuf", ""))
    key = tuple(
        display.get(name, "")
        for name in (
            "msg_size_display",
            "component",
            "type",
            "unit_budget_kb",
            "sndhwm",
            "rcvhwm",
            "effective_sndbuf_kb",
            "effective_rcvbuf_kb",
        )
    )
    if key in seen_display:
        continue
    seen_display.add(key)
    display_rows.append(display)
if not display_rows:
    raise SystemExit(0)
print("    Auto-HWM detail:")
emit_markdown_table(
    "      ",
    (
        ("Size(B)", "msg_size_display"),
        ("Component", "component"),
        ("Type", "type"),
        ("UnitBudget(KB)", "unit_budget_kb"),
        ("SNDHWM", "sndhwm"),
        ("RCVHWM", "rcvhwm"),
        ("SNDBUF(KB)", "effective_sndbuf_kb"),
        ("RCVBUF(KB)", "effective_rcvbuf_kb"),
    ),
    display_rows,
)
PY
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pattern)
      require_arg "$1" "${2:-}"
      PATTERN="${2:-}"
      shift
      ;;
    --transports)
      require_arg "$1" "${2:-}"
      TRANSPORTS="${2:-}"
      shift
      ;;
    --msg-sizes)
      require_arg "$1" "${2:-}"
      MSG_SIZES="${2:-}"
      shift
      ;;
    --clients)
      require_arg "$1" "${2:-}"
      CLIENTS="${2:-}"
      shift
      ;;
    --reuse-build)
      REUSE_BUILD=1
      ;;
    --clean-build)
      CLEAN_BUILD=1
      ;;
    --output)
      require_arg "$1" "${2:-}"
      OUTPUT_PATH="${2:-}"
      shift
      ;;
    --pin-cpu)
      PIN_CPU=1
      ;;
    --io-threads)
      require_arg "$1" "${2:-}"
      COMMON_IO_THREADS="${2:-}"
      shift
      ;;
    --server-io-threads)
      require_arg "$1" "${2:-}"
      SERVER_IO_THREADS="${2:-}"
      shift
      ;;
    --client-io-threads)
      require_arg "$1" "${2:-}"
      CLIENT_IO_THREADS="${2:-}"
      shift
      ;;
    --hwm)
      require_arg "$1" "${2:-}"
      HWM="${2:-}"
      shift
      ;;
    --send-hwm)
      require_arg "$1" "${2:-}"
      SNDHWM="${2:-}"
      shift
      ;;
    --recv-hwm)
      require_arg "$1" "${2:-}"
      RCVHWM="${2:-}"
      shift
      ;;
    --buf)
      require_arg "$1" "${2:-}"
      SNDBUF="${2:-}"
      RCVBUF="${2:-}"
      shift
      ;;
    --sndbuf)
      require_arg "$1" "${2:-}"
      SNDBUF="${2:-}"
      shift
      ;;
    --rcvbuf)
      require_arg "$1" "${2:-}"
      RCVBUF="${2:-}"
      shift
      ;;
    --sndtimeo|--send-timeout-ms)
      require_arg "$1" "${2:-}"
      SNDTIMEO_MS="${2:-}"
      shift
      ;;
    --rcvtimeo|--recv-timeout-ms)
      require_arg "$1" "${2:-}"
      RCVTIMEO_MS="${2:-}"
      shift
      ;;
    --connect-concurrency)
      require_arg "$1" "${2:-}"
      CONNECT_CONCURRENCY="${2:-}"
      shift
      ;;
    --transport-transition-ms)
      require_arg "$1" "${2:-}"
      TRANSPORT_TRANSITION_MS="${2:-}"
      shift
      ;;
    --pattern-transition-ms)
      require_arg "$1" "${2:-}"
      PATTERN_TRANSITION_MS="${2:-}"
      shift
      ;;
    --server-ready-timeout-ms)
      require_arg "$1" "${2:-}"
      SERVER_READY_TIMEOUT_MS="${2:-}"
      shift
      ;;
    --connect-ready-timeout-ms)
      require_arg "$1" "${2:-}"
      READY_TIMEOUT_MS="${2:-}"
      shift
      ;;
    --monitor-hwm-bytes)
      require_arg "$1" "${2:-}"
      MONITOR_HWM="${2:-}"
      shift
      ;;
    --server-shutdown-timeout-ms)
      require_arg "$1" "${2:-}"
      SERVER_SHUTDOWN_TIMEOUT_MS="${2:-}"
      SERVER_SHUTDOWN_TIMEOUT_OVERRIDE="${SERVER_SHUTDOWN_TIMEOUT_MS}"
      shift
      ;;
    --server-bind-port)
      require_arg "$1" "${2:-}"
      SERVER_BIND_PORT="${2:-}"
      shift
      ;;
    --auto-hwm-profile)
      require_arg "$1" "${2:-}"
      CTX_AUTO_HWM_PROFILE="${2:-}"
      shift
      ;;
    --duration)
      require_arg "$1" "${2:-}"
      DURATION="${2:-}"
      shift
      ;;
    --latency-duration)
      require_arg "$1" "${2:-}"
      LATENCY_DURATION="${2:-}"
      shift
      ;;
    --latency-duration=*)
      LATENCY_DURATION="${1#--latency-duration=}"
      ;;
    --part-count)
      require_arg "$1" "${2:-}"
      PART_COUNT="${2:-}"
      shift
      ;;
    --runs)
      require_arg "$1" "${2:-}"
      RUNS="${2:-}"
      shift
      ;;
    --runs=*)
      RUNS="${1#--runs=}"
      ;;
    --results-dir)
      require_arg "$1" "${2:-}"
      RESULTS_ROOT="${2:-}"
      shift
      ;;
    --results-tag)
      require_arg "$1" "${2:-}"
      RESULTS_TAG="${2:-}"
      shift
      ;;
    --core-version)
      shift
      ;;
    --core-version=*)
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
  shift
done

validate_uint "--duration" "${DURATION}"
LATENCY_DURATION="${LATENCY_DURATION:-${DURATION}}"
validate_uint "--latency-duration" "${LATENCY_DURATION}"
validate_uint "--runs" "${RUNS}"
if [[ "${PART_COUNT}" != "1" && "${PART_COUNT}" != "2" ]]; then
  echo "--part-count must be 1 or 2." >&2
  exit 1
fi
export PERF_PART_COUNT="${PART_COUNT}"
validate_uint "PERF_MULTI_CONNECT_READY_TIMEOUT_MS" "${READY_TIMEOUT_MS}"
validate_nonnegative_uint "PERF_MULTI_SERVER_READY_TIMEOUT_MS" "${SERVER_READY_TIMEOUT_MS}"
validate_nonnegative_uint "PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS" "${SERVER_SHUTDOWN_TIMEOUT_MS}"
validate_uint "PERF_MULTI_TIMEOUT_SECONDS" "${RESULT_TIMEOUT_SECONDS}"
CASE_TIMEOUT_SECONDS=$(( RESULT_TIMEOUT_SECONDS + 2 * LATENCY_DURATION ))
validate_nonnegative_uint "PERF_MULTI_TRANSPORT_TRANSITION_MS" "${TRANSPORT_TRANSITION_MS}"
validate_nonnegative_uint "PERF_MULTI_PATTERN_TRANSITION_MS" "${PATTERN_TRANSITION_MS}"
validate_nonnegative_uint "PERF_MULTI_MONITOR_HWM_BYTES" "${MONITOR_HWM}"
validate_nonnegative_uint "PERF_MULTI_SERVER_BIND_PORT" "${SERVER_BIND_PORT}"
if (( SERVER_BIND_PORT > 65535 )); then
  echo "PERF_MULTI_SERVER_BIND_PORT must be in range 0..65535." >&2
  exit 1
fi
validate_uint "PERF_MULTI_SNDTIMEO_MS" "${SNDTIMEO_MS}"
validate_uint "PERF_MULTI_RCVTIMEO_MS" "${RCVTIMEO_MS}"
validate_byte_size_token "PERF_MULTI_SNDBUF" "${SNDBUF}"
validate_byte_size_token "PERF_MULTI_RCVBUF" "${RCVBUF}"
case "${CTX_AUTO_HWM_PROFILE}" in
  ""|compact|low_latency|low-latency|balanced|throughput) ;;
  *)
    echo "PERF_CTX_AUTO_HWM_PROFILE must be compact, low_latency, balanced, or throughput." >&2
    exit 1
    ;;
esac
case "${CTX_AUTO_HWM_ENABLE}" in
  0|1) ;;
  *)
    echo "PERF_CTX_AUTO_HWM_ENABLE must be 0 or 1." >&2
    exit 1
    ;;
esac
if [[ -n "${COMMON_IO_THREADS}" ]]; then
  validate_uint "--io-threads" "${COMMON_IO_THREADS}"
fi
if [[ -n "${SERVER_IO_THREADS}" ]]; then
  validate_uint "--server-io-threads" "${SERVER_IO_THREADS}"
fi
if [[ -n "${CLIENT_IO_THREADS}" ]]; then
  validate_uint "--client-io-threads" "${CLIENT_IO_THREADS}"
fi
if [[ -n "${CONNECT_CONCURRENCY}" ]]; then
  validate_uint "--connect-concurrency" "${CONNECT_CONCURRENCY}"
fi
if [[ -n "${HWM}" ]]; then
  validate_uint "--hwm" "${HWM}"
fi
if [[ -n "${SNDHWM}" ]]; then
  validate_uint "--send-hwm" "${SNDHWM}"
fi
if [[ -n "${RCVHWM}" ]]; then
  validate_uint "--recv-hwm" "${RCVHWM}"
fi
if [[ -n "${HWM}${SNDHWM}${RCVHWM}${SNDBUF}${RCVBUF}" && "${ALLOW_MANUAL_SOCKET_OVERRIDES}" != "1" ]]; then
  echo "Error: manual HWM/SNDBUF/RCVBUF overrides are debug-only." >&2
  echo "Set PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES=1 to use --hwm/--send-hwm/--recv-hwm/--buf/--sndbuf/--rcvbuf." >&2
  exit 1
fi

if [[ -n "${CLIENTS}" ]]; then
  validate_uint "--clients" "${CLIENTS}"
fi

if [[ -n "${MSG_SIZES}" && ! "${MSG_SIZES}" =~ ^[0-9]+(,[0-9]+)*$ ]]; then
  echo "--msg-sizes must be a comma-separated list of positive integers." >&2
  exit 1
fi

if [[ ! "${TRANSPORTS}" =~ ^[a-z]+(,[a-z]+)*$ ]]; then
  echo "--transports must be a comma-separated list of transport names." >&2
  exit 1
fi

PATTERN="$(normalize_multi_pattern_csv "${PATTERN}")"
if [[ ",${PATTERN}," == *,STREAM,* || ",${PATTERN}," == *_REQREP,* ]]; then
  REPLIER_DRAIN_TIMEOUT_MS="$(<"${SCRIPT_DIR}/stream_drain_timeout_ms.txt")"
  replier_drain_decimal="^0*([0-9]{1,${#REPLIER_DRAIN_TIMEOUT_MS}})$"
  if [[ "${SERVER_SHUTDOWN_TIMEOUT_OVERRIDE}" =~ ${replier_drain_decimal} ]]; then
    replier_drain_override=$((10#${BASH_REMATCH[1]}))
    if (( replier_drain_override < REPLIER_DRAIN_TIMEOUT_MS )); then
      REPLIER_DRAIN_TIMEOUT_MS="${replier_drain_override}"
    fi
  fi
  # Allow for the SECONDS tick boundary and for STOP observation and exit.
  REPLIER_SERVER_GRACE_SECONDS=$(( $(shutdown_timeout_seconds "${REPLIER_DRAIN_TIMEOUT_MS}") + 2 ))
  server_shutdown_seconds="$(shutdown_timeout_seconds)"
  if (( server_shutdown_seconds > REPLIER_SERVER_GRACE_SECONDS )); then
    REPLIER_SERVER_GRACE_SECONDS="${server_shutdown_seconds}"
  fi
fi
validate_reuse_outputs
EFFECTIVE_MSG_SIZES_DISPLAY="$(effective_msg_sizes_display "${PATTERN}" "${MSG_SIZES}")"
EFFECTIVE_CLIENTS_DISPLAY="$(effective_clients_display "${PATTERN}" "${CLIENTS}")"
if [[ -n "${SERVER_IO_THREADS}" ]]; then
  display_server_io_threads="${SERVER_IO_THREADS}"
elif [[ -n "${COMMON_IO_THREADS}" ]]; then
  display_server_io_threads="${COMMON_IO_THREADS} (from PERF_IO_THREADS)"
elif [[ -n "${EFFECTIVE_DEFAULT_IO_THREADS}" ]]; then
  display_server_io_threads="${EFFECTIVE_DEFAULT_IO_THREADS} (default)"
else
  display_server_io_threads="4 (default)"
fi
if [[ -n "${CLIENT_IO_THREADS}" ]]; then
  display_client_io_threads="${CLIENT_IO_THREADS}"
elif [[ -n "${COMMON_IO_THREADS}" ]]; then
  display_client_io_threads="${COMMON_IO_THREADS} (from PERF_IO_THREADS)"
elif [[ -n "${EFFECTIVE_DEFAULT_IO_THREADS}" ]]; then
  display_client_io_threads="${EFFECTIVE_DEFAULT_IO_THREADS} (default)"
else
  display_client_io_threads="4 (default)"
fi
if [[ "${ALLOW_MANUAL_SOCKET_OVERRIDES}" == "1" ]]; then
  DISPLAY_HWM="${HWM:-auto-hwm}"
  DISPLAY_SNDHWM="${SNDHWM:-${HWM:-auto-hwm}}"
  DISPLAY_RCVHWM="${RCVHWM:-${HWM:-auto-hwm}}"
  DISPLAY_SNDBUF="${SNDBUF:--1}"
  DISPLAY_RCVBUF="${RCVBUF:--1}"
else
  DISPLAY_HWM="auto-hwm"
  DISPLAY_SNDHWM="auto-hwm"
  DISPLAY_RCVHWM="auto-hwm"
  DISPLAY_SNDBUF="-1"
  DISPLAY_RCVBUF="-1"
fi
display_connect_concurrency="${CONNECT_CONCURRENCY:-}"
if [[ -z "${display_connect_concurrency}" ]]; then
  if [[ "${EFFECTIVE_CLIENTS_DISPLAY}" =~ ^[0-9]+$ && "${EFFECTIVE_CLIENTS_DISPLAY}" -ge 10000 ]]; then
    display_connect_concurrency="1024 (default)"
  else
    display_connect_concurrency="128 (default)"
  fi
fi
display_pin_cpu="off"
if [[ "${PIN_CPU}" -eq 1 ]]; then
  display_pin_cpu="on"
fi
mkdir -p "${RESULTS_ROOT}/multi/tmp" "${RESULTS_ROOT}/multi/report"

platform="$(normalize_platform)"
timestamp="$(date +%Y%m%d_%H%M%S)"
REPORT_PREFIX="perf_dotnet_"
report_base="${REPORT_PREFIX}multi_${platform}_${timestamp}"
if [[ -n "${RESULTS_TAG}" ]]; then
  report_base="${report_base}_${RESULTS_TAG}"
fi
REPORT="${RESULTS_ROOT}/multi/report/${report_base}.txt"
: > "${REPORT}"
if [[ -n "${OUTPUT_PATH}" ]]; then
  mkdir -p "$(dirname "${OUTPUT_PATH}")"
  : > "${OUTPUT_PATH}"
fi
prune_report_dir "${RESULTS_ROOT}/multi/report" \
  "${PERF_RESULTS_MAX_FILES:-100}"
FAILURES_FILE="${RESULTS_ROOT}/multi/tmp/${report_base}.failures.csv"
RESULT_DATA_FILE="${RESULTS_ROOT}/multi/tmp/${report_base}.result_data.csv"
: > "${FAILURES_FILE}"
: > "${RESULT_DATA_FILE}"

record_failure() {
  local pattern="${1:-}"
  local transport="${2:-}"
  local size="${3:-}"
  local run_index="${4:-}"
  local reason="${5:-}"
  printf '%s,%s,%s,%s,%s\n' \
    "${pattern}" "${transport}" "${size}" "${run_index}" "${reason}" >> "${FAILURES_FILE}"
  failure_count=$(( ${failure_count:-0} + 1 ))
  print_line "    Testing ${transport} | ${size}B:"
  emit_failure_row "${size}"
  if [[ "${PERF_FAIL_FAST:-0}" == "1" ]]; then
    stop_early=1
    status=1
  fi
}

run_multi_process() {
  local role="$1"
  local log_path="$2"
  local endpoint="${3:-}"
  local control_fd="${4:-}"
  local background="${5:-0}"
  shift 5
  local extra_args=("$@")
  local shell_cmd="${PERF_BINARY@Q} --multi-${role} ${pattern@Q} ${transport@Q} ${size@Q}"
  local role_io_threads="${COMMON_IO_THREADS:-${EFFECTIVE_DEFAULT_IO_THREADS:-4}}"
  if [[ "${role}" == "server" && -n "${SERVER_IO_THREADS}" ]]; then
    role_io_threads="${SERVER_IO_THREADS}"
  elif [[ "${role}" == "client" && -n "${CLIENT_IO_THREADS}" ]]; then
    role_io_threads="${CLIENT_IO_THREADS}"
  fi
  local effective_ready_timeout="${READY_TIMEOUT_MS}"
  local server_shutdown_timeout_ms="${SERVER_SHUTDOWN_TIMEOUT_MS}"
  if [[ "${pattern}" == "STREAM" && "${role}" == "server" ]]; then
    role_io_threads="${SERVER_IO_THREADS:-${PERF_MULTI_STREAM_SERVER_IO_THREADS:-${PERF_STREAM_SERVER_IO_THREADS:-${role_io_threads}}}}"
  fi
  if [[ "${role}" == "server" && ( "${pattern}" == "STREAM" || "${pattern}" == *_REQREP ) ]]; then
    server_shutdown_timeout_ms="${REPLIER_DRAIN_TIMEOUT_MS}"
  fi
  local env_prefix=(
    "PERF_PATTERN=${pattern}"
    "PERF_MULTI_PATTERN=${pattern}"
    "PERF_MULTI_TRANSPORT=${transport}"
    "PERF_MULTI_COMPONENT=${role}"
    "PERF_DOTNET_SERVER_STATS=${PERF_DOTNET_SERVER_STATS:-0}"
    "PERF_DOTNET_TIMING=${PERF_DOTNET_TIMING:-0}"
    # Match bindings/c/perf/multi/common/perf_multi_runtime.hpp:54:
    # bench_io_threads() default = 4. .NET default was 0 (no override =>
    # zlink ctx default 1), which capped per-process to single-core
    # throughput vs C's multi-core internal IO workers.
    "PERF_IO_THREADS=${role_io_threads}"
    "PERF_MULTI_CLIENTS=${pattern_clients}"
    "PERF_MULTI_DURATION_SECONDS=${DURATION}"
    "PERF_MULTI_LATENCY_DURATION_SECONDS=${LATENCY_DURATION}"
    "PERF_MULTI_CONNECT_READY_TIMEOUT_MS=${effective_ready_timeout}"
    "PERF_MULTI_SERVER_READY_TIMEOUT_MS=${SERVER_READY_TIMEOUT_MS}"
    "PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS=${server_shutdown_timeout_ms}"
    "PERF_MULTI_SERVER_BIND_PORT=${SERVER_BIND_PORT}"
    "PERF_MULTI_SNDTIMEO_MS=${SNDTIMEO_MS}"
    "PERF_MULTI_RCVTIMEO_MS=${RCVTIMEO_MS}"
    "PERF_MULTI_MONITOR_HWM_BYTES=${MONITOR_HWM}"
    "PERF_CTX_AUTO_HWM_ENABLE=${CTX_AUTO_HWM_ENABLE}"
    "PERF_CTX_AUTO_HWM_PROFILE=${CTX_AUTO_HWM_PROFILE}"
    "DOTNET_TieredCompilation=1"
    "DOTNET_TC_QuickJitForLoops=1"
    "DOTNET_ReadyToRun=1"
  )
  if [[ -n "${PERF_MULTI_CONTROL_FILE:-}" ]]; then
    env_prefix+=("PERF_MULTI_CONTROL_FILE=${PERF_MULTI_CONTROL_FILE}")
  fi
  if [[ -n "${CONNECT_CONCURRENCY}" ]]; then
    env_prefix+=("PERF_MULTI_CONNECT_CONCURRENCY=${CONNECT_CONCURRENCY}")
  fi
  if [[ "${ALLOW_MANUAL_SOCKET_OVERRIDES}" == "1" ]]; then
    env_prefix+=("PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES=1")
    [[ -n "${HWM}" ]] && env_prefix+=("PERF_MULTI_HWM=${HWM}")
    [[ -n "${SNDHWM}" ]] && env_prefix+=("PERF_MULTI_SNDHWM=${SNDHWM}")
    [[ -n "${RCVHWM}" ]] && env_prefix+=("PERF_MULTI_RCVHWM=${RCVHWM}")
    [[ -n "${SNDBUF}" ]] && env_prefix+=("PERF_MULTI_SNDBUF=${SNDBUF}")
    [[ -n "${RCVBUF}" ]] && env_prefix+=("PERF_MULTI_RCVBUF=${RCVBUF}")
  fi

  if [[ -n "${endpoint}" ]]; then
    shell_cmd+=" --endpoint ${endpoint@Q}"
  fi

  local extra_arg
  for extra_arg in "${extra_args[@]}"; do
    shell_cmd+=" ${extra_arg@Q}"
  done

  if [[ "${PIN_CPU}" -eq 1 && "$(uname -s)" == Linux* ]] \
    && command -v taskset >/dev/null 2>&1; then
    shell_cmd="taskset -c 1 ${shell_cmd}"
  fi

  if [[ "${background}" == "1" ]]; then
    if [[ -n "${control_fd}" ]]; then
      if [[ "${control_fd}" =~ ^[0-9]+$ ]]; then
        env "${env_prefix[@]}" bash -lc "${shell_cmd}" <&${control_fd} > "${log_path}" 2>&1 &
      else
        env "${env_prefix[@]}" bash -lc "${shell_cmd}" < "${control_fd}" > "${log_path}" 2>&1 &
      fi
    else
      env "${env_prefix[@]}" bash -lc "${shell_cmd}" > "${log_path}" 2>&1 &
    fi
    return 0
  fi

  if [[ -n "${control_fd}" ]]; then
    env "${env_prefix[@]}" bash -lc "${shell_cmd}" <&${control_fd} > "${log_path}" 2>&1
  else
    if command -v timeout >/dev/null 2>&1; then
      env "${env_prefix[@]}" timeout "${CASE_TIMEOUT_SECONDS}s" \
        bash -lc "${shell_cmd}" > "${log_path}" 2>&1
    else
      env "${env_prefix[@]}" bash -lc "${shell_cmd}" > "${log_path}" 2>&1
    fi
  fi
}

run_external_stream_client() {
  local endpoint="$1"
  local control_fifo="$2"
  local stream_clients="${pattern_clients}"
  local stream_completion_wait_ms="${PERF_MULTI_STREAM_COMPLETION_WAIT_MS:-${PERF_STREAM_COMPLETION_WAIT_MS:-500}}"
  local cmd=(
    "${STREAM_CLIENT}" --transport "${transport}" --pattern STREAM
    --sizes "${size}" --runs 1 --duration "${DURATION}"
    --latency-duration "${LATENCY_DURATION}"
    --ccu "${stream_clients}" --send-stop-token 0 --endpoint "${endpoint}"
    --completion-wait-ms "${stream_completion_wait_ms}"
    --start-gate 1
    --io-threads "${CLIENT_IO_THREADS:-${PERF_MULTI_STREAM_CLIENT_IO_THREADS:-${PERF_STREAM_CLIENT_IO_THREADS:-${COMMON_IO_THREADS:-${EFFECTIVE_DEFAULT_IO_THREADS:-4}}}}}"
  )
  if [[ "${PIN_CPU}" -eq 1 && "$(uname -s)" == Linux* ]] \
    && command -v taskset >/dev/null 2>&1; then
    cmd=(taskset -c 1 "${cmd[@]}")
  fi
  env \
    "PERF_PATTERN=${pattern}" \
    "PERF_MULTI_PATTERN=${pattern}" \
    "PERF_MULTI_TRANSPORT=${transport}" \
    "PERF_MULTI_COMPONENT=client" \
    "${cmd[@]}" < "${control_fifo}" > "${client_log}" 2>&1 &
  STREAM_CLIENT_PID=$!
}

ensure_build_output
prepare_core_runtime
if [[ ",${PATTERN}," == *,STREAM,* ]]; then
  ensure_stream_client
fi

if ! PERF_BINARY="$(resolve_perf_binary "${PROJECT_DIR}" "Zlink.BindingBench.Multi")"; then
  echo "multi benchmark binary not found under ${PROJECT_DIR}/bin/${CONFIGURATION}/net8.0." >&2
  echo "Gate 1 build output is required before smoke." >&2
  exit 1
fi

# ITEM 1: META clients value mirrors C resolve_clients_meta:
# env PERF_MULTI_CLIENTS/PERF_CLIENTS if numeric; otherwise the configured
# default clients, with the stream default when every selected pattern is stream.
META_CLIENTS=""
if [[ "${CLIENTS:-}" =~ ^[0-9]+$ ]]; then
  META_CLIENTS="${CLIENTS}"
elif [[ "${PERF_CLIENTS:-}" =~ ^[0-9]+$ ]]; then
  META_CLIENTS="${PERF_CLIENTS}"
else
  _all_stream=1
  for _p in "${PATTERN//,/ }"; do
    case "${_p}" in
      STREAM) ;;
      *) _all_stream=0 ;;
    esac
  done
  if [[ "${_all_stream}" -eq 1 ]]; then
    META_CLIENTS="${EFFECTIVE_DEFAULT_STREAM_CLIENTS}"
  else
    META_CLIENTS="${EFFECTIVE_DEFAULT_CLIENTS}"
  fi
fi
print_meta_block "${META_CLIENTS}"

# C canonical `routed_echo_per_socket_payload`
# (bindings/c/perf/run_comparison.py:3908-3918): only the two SENDSEND patterns
# borrow a per-socket payload, and only over tcp. REQREP is NOT one of them.
ROUTED_ECHO_PER_SOCKET_PAYLOAD="none"
case ",${PATTERN}," in
  *,DEALER_ROUTER,*|*,DEALER_ROUTER_SENDSEND,*|*,ROUTER_ROUTER,*|*,ROUTER_ROUTER_SENDSEND,*)
    case ",${TRANSPORTS}," in
      *,tcp,*) ROUTED_ECHO_PER_SOCKET_PAYLOAD="tcp" ;;
    esac
    ;;
esac

# C multi engine (bindings/c/perf/run_comparison.py print_effective_options)
# emits this block twice with identical body: once labelled "(start)" before
# the patterns and once labelled "(result)" right before "## Result Data".
# Emit byte-identically for both labels.
print_effective_options() {
  local label="$1"
  print_line "## Effective Options (${label})"
  print_line "- lang: dotnet"
  print_line "- suite: multi"
  print_line "- runs: ${RUNS}"
  print_line "- patterns: ${PATTERN}"
  print_line "- transports: ${TRANSPORTS}"
  print_line "- msg_sizes: ${EFFECTIVE_MSG_SIZES_DISPLAY}"
  print_line "- routed_echo_per_socket_payload: ${ROUTED_ECHO_PER_SOCKET_PAYLOAD}"
  print_line "- duration_seconds: ${DURATION}"
  print_line "- latency_duration_seconds: ${LATENCY_DURATION}"
  print_line "- clients: ${EFFECTIVE_CLIENTS_DISPLAY}"
  print_line "- default_clients: ${EFFECTIVE_DEFAULT_CLIENTS}"
  print_line "- default_stream_clients: ${EFFECTIVE_DEFAULT_STREAM_CLIENTS}"
  print_line "- service_clients: auto"
  print_line "- server_io_threads: ${display_server_io_threads}"
  print_line "- client_io_threads: ${display_client_io_threads}"
  print_line "- hwm: ${DISPLAY_HWM}"
  print_line "- sndhwm: ${DISPLAY_SNDHWM}"
  print_line "- rcvhwm: ${DISPLAY_RCVHWM}"
  print_line "- sndbuf: ${DISPLAY_SNDBUF}"
  print_line "- rcvbuf: ${DISPLAY_RCVBUF}"
  print_line "- ctx_auto_hwm_enable: ${CTX_AUTO_HWM_ENABLE}"
  print_line "- ctx_auto_hwm_profile: ${CTX_AUTO_HWM_PROFILE}"
  print_line "- sndtimeo_ms: ${SNDTIMEO_MS}"
  print_line "- rcvtimeo_ms: ${RCVTIMEO_MS}"
  print_line "- connect_concurrency: ${display_connect_concurrency}"
  print_line "- connect_ready_timeout_ms: ${READY_TIMEOUT_MS}"
  print_line "- monitor_hwm_bytes: ${MONITOR_HWM}"
  print_line "- server_ready_timeout_ms: ${SERVER_READY_TIMEOUT_MS}"
  print_line "- server_shutdown_timeout_ms: ${SERVER_SHUTDOWN_TIMEOUT_MS}"
  if [[ ",${PATTERN}," == *,STREAM,* ]]; then
    print_line "- stream_drain_timeout_ms: ${REPLIER_DRAIN_TIMEOUT_MS}"
  fi
  print_line "- server_bind_port: ${SERVER_BIND_PORT}"
  print_line "- transport_transition_ms: ${TRANSPORT_TRANSITION_MS}"
  print_line "- pattern_transition_ms: ${PATTERN_TRANSITION_MS}"
  print_line "- lat_timeout_ms: ${PERF_MULTI_LAT_TIMEOUT_MS:-5000}"
  print_line "- stream_non_tcp_clients_max: ${STREAM_NON_TCP_CLIENTS_MAX}"
  print_line "- disable_resource_metrics: ${PERF_DISABLE_RESOURCE_METRICS:-0}"
  print_line "- timeout_seconds: ${TIMEOUT_SECONDS_DISPLAY}"
}

print_effective_options "start"

IFS=',' read -r -a patterns <<< "${PATTERN}"
IFS=',' read -r -a transports <<< "${TRANSPORTS}"

status=0
result_lines=0
expected_result_lines=0
failure_count=0
success_count=0
unsupported_count=0
skip_count=0
stop_early=0
for (( run_index=1; run_index<=RUNS; run_index++ )); do
  if [[ "${stop_early}" -eq 1 ]]; then
    break
  fi
  for pattern_index in "${!patterns[@]}"; do
    if [[ "${stop_early}" -eq 1 ]]; then
      break
    fi
    pattern="${patterns[pattern_index]}"
    pattern="${pattern//[[:space:]]/}"
    [[ -n "${pattern}" ]] || continue

    pattern_msg_sizes="$(msg_sizes_for_pattern "${pattern}" "${MSG_SIZES}")"
    requested_pattern_clients="${CLIENTS}"
    if [[ -z "${requested_pattern_clients}" ]]; then
      requested_pattern_clients="$(default_clients_for_pattern "${pattern}")"
    fi
    pattern_clients="${requested_pattern_clients}"

    IFS=',' read -r -a msg_sizes <<< "${pattern_msg_sizes}"
    pattern_kind="one-way"
    case "${pattern}" in
      DEALER_ROUTER|DEALER_ROUTER_SENDSEND|DEALER_ROUTER_REQREP|ROUTER_ROUTER|ROUTER_ROUTER_SENDSEND|ROUTER_ROUTER_REQREP|STREAM)
        pattern_kind="echo"
        ;;
    esac
    # ITEM 1: C multi engine prints the pattern separator only BETWEEN
    # patterns (pattern_idx > 0), with no leading separator/blank before the
    # first pattern and no blank line between Effective Options and the
    # first "## PATTERN".
    if [[ "${FIRST_PATTERN_EMITTED:-0}" -eq 1 ]]; then
      print_line ""
      print_line "==============================================================================="
      print_line ""
    fi
    FIRST_PATTERN_EMITTED=1
    print_line "## PATTERN: ${pattern} (${pattern_kind})"
    print_line "  > Benchmarking current for ${pattern}..."
    pattern_auto_hwm_logs=()

    for transport_index in "${!transports[@]}"; do
      if [[ "${stop_early}" -eq 1 ]]; then
        break
      fi
      transport="${transports[transport_index]}"
      transport="${transport//[[:space:]]/}"
      [[ -n "${transport}" ]] || continue
      # Resolve the transport cap before starting either role. The server
      # consumes PERF_MULTI_CLIENTS as its exact CONNECTION_READY target and
      # the shared STREAM client consumes the same effective count as --ccu.
      pattern_clients="$(effective_clients_for_transport \
        "${pattern}" "${transport}" "${requested_pattern_clients}")"
      if [[ "${transport}" == "inproc" ]]; then
        print_line "UNSUPPORTED,dotnet,${pattern},${transport}"
        unsupported_count=$((unsupported_count + 1))
        continue
      fi

      print_line "    Testing ${transport}:"
      print_line "      | Size     |         Throughput |      Bandwidth |  Lat.Mean(ms) |   Lat.P95(ms) |   Lat.P99(ms) |"
      print_line "      |----------|--------------------|----------------|---------------|---------------|---------------|"

      for size in "${msg_sizes[@]}"; do
        if [[ "${stop_early}" -eq 1 ]]; then
          break
        fi
        size="${size//[[:space:]]/}"
        [[ -n "${size}" ]] || continue
        expected_result_lines=$((expected_result_lines + 5))

        metrics_file="${RESULTS_ROOT}/multi/tmp/${pattern,,}_${transport}_${size}_run${run_index}.metrics"
        : > "${metrics_file}"
        server_log="${RESULTS_ROOT}/multi/tmp/${pattern,,}_${transport}_${size}_server_run${run_index}.log"
        client_log="${RESULTS_ROOT}/multi/tmp/${pattern,,}_${transport}_${size}_client_run${run_index}.log"
        server_control_fifo="${RESULTS_ROOT}/multi/tmp/${pattern,,}_${transport}_${size}_server_run${run_index}.ctl"
        client_control_fifo="${RESULTS_ROOT}/multi/tmp/${pattern,,}_${transport}_${size}_client_run${run_index}.ctl"
        rm -f "${server_log}" "${client_log}" \
          "${server_control_fifo}" "${client_control_fifo}"

        server_control_fd=''
        client_control_fd=''
        server_endpoint=''
        server_pid=0
        server_started=0
        native_control_mode=0
        native_control_file="${RESULTS_ROOT}/multi/tmp/${pattern,,}_${transport}_${size}_run${run_index}.control"
        unset PERF_MULTI_CONTROL_FILE
        if [[ "$(normalize_platform)" == "windows" \
              && ("${pattern}" == "DEALER_DEALER" \
                  || "${pattern}" == "PUBSUB" \
                  || "${pattern}" == "STREAM") ]]; then
          native_control_mode=1
          : > "${native_control_file}"
          export PERF_MULTI_CONTROL_FILE="${native_control_file}"
        fi
        if pattern_uses_control_pipe "${pattern}"; then
          if [[ "${native_control_mode}" -eq 1 ]]; then
            run_multi_process "server" "${server_log}" "" "" 1
          else
            mkfifo "${server_control_fifo}"
            run_multi_process "server" "${server_log}" "" "${server_control_fifo}" 1
          fi
          server_pid=$!
          if [[ "${native_control_mode}" -eq 1 ]]; then
            exec {server_control_fd}>/dev/null
          else
            exec {server_control_fd}>"${server_control_fifo}"
            if [[ "$(normalize_platform)" != "windows" ]]; then
              rm -f "${server_control_fifo}"
            fi
          fi
        else
          run_multi_process "server" "${server_log}" "" "" 1
          server_pid=$!
        fi
        if server_endpoint="$(wait_for_ready_endpoint "${server_log}" "${SERVER_READY_TIMEOUT_MS}")"; then
          server_started=1
        else
          terminate_pid "${server_pid}"
        fi

        if [[ "${server_started}" -ne 1 ]]; then
          if unsupported_line="$(extract_unsupported_line "${pattern}" "${transport}" "${server_log}" 2>/dev/null)"; then
            print_line "${unsupported_line}"
            unsupported_count=$((unsupported_count + 1))
            expected_result_lines=$((expected_result_lines - 5))
            if [[ -n "${server_control_fd}" ]]; then
              exec {server_control_fd}>&-
            fi
            continue
          fi
          cat "${server_log}" >&2 || true
          echo "server did not become ready for ${pattern} ${transport} ${size}" >&2
          record_failure "${pattern}" "${transport}" "${size}" "${run_index}" "server_ready_timeout"
          if [[ -n "${server_control_fd}" ]]; then
            exec {server_control_fd}>&-
          fi
          status=1
          continue
        fi

        if [[ "${pattern}" == "STREAM" ]]; then
          mkfifo "${client_control_fifo}"
          run_external_stream_client "${server_endpoint}" "${client_control_fifo}"
          client_pid="${STREAM_CLIENT_PID}"
          exec {client_control_fd}>"${client_control_fifo}"
          if [[ "$(normalize_platform)" != "windows" ]]; then
            rm -f "${client_control_fifo}"
          fi

          stream_failure_reason=''
          if ! wait_for_exact_control_token "${client_log}" CLIENT_READY \
              "${size}" "${READY_TIMEOUT_MS}"; then
            stream_failure_reason='client_ready_timeout_or_mismatch'
          else
            if ! try_write_control_line "${server_control_fd}" 'START,%s\n' "${size}"; then
              stream_failure_reason='server_start_write_failed'
            elif ! wait_for_exact_control_token "${server_log}" SERVER_START_READY \
                "${size}" "${READY_TIMEOUT_MS}"; then
              stream_failure_reason='server_start_ready_timeout_or_mismatch'
            elif ! printf 'START,%s\n' "${size}" >&${client_control_fd}; then
              stream_failure_reason='client_start_write_failed'
            fi
          fi

          if [[ -z "${stream_failure_reason}" ]]; then
            wait_for_pid_exit_zero "${client_pid}" "${RESULT_TIMEOUT_SECONDS}" \
              "${pattern} client" || stream_failure_reason="stream_client_exit_$?"
            client_pid=0
          fi

          if [[ "${client_pid}" -ne 0 ]]; then
            printf 'STOP\n' >&${client_control_fd} 2>/dev/null || true
            terminate_pid "${client_pid}"
          fi
          exec {client_control_fd}>&-
          write_control_line "${server_control_fd}" 'STOP\n'
          server_rc=0
          wait_for_pid_exit_zero "${server_pid}" "${REPLIER_SERVER_GRACE_SECONDS}" \
            "${pattern} server" || server_rc=$?
          exec {server_control_fd}>&-

          server_failure_line=''
          if [[ "${server_rc}" -ne 0 ]]; then
            server_failure_line="$(grep -m1 -xE \
              'multi_server_error:stream_echo:(stream_route_overflow|stream_stop_undelivered)'$'\r?' \
              "${server_log}" || true)"
          fi
          if [[ -n "${server_failure_line}" ]]; then
            server_failure_line="${server_failure_line%$'\r'}"
            stream_failure_reason="${server_failure_line##*:}"
            print_line "FAIL,current,STREAM,${transport},${size},${stream_failure_reason}"
          elif [[ -n "${stream_failure_reason}" ]]; then
            if unsupported_line="$(extract_unsupported_line "${pattern}" "${transport}" "${client_log}" "${server_log}" 2>/dev/null)"; then
              print_line "${unsupported_line}"
              unsupported_count=$((unsupported_count + 1))
              expected_result_lines=$((expected_result_lines - 5))
              continue
            fi
          elif [[ "${server_rc}" -ne 0 ]]; then
            stream_failure_reason="process_exit_nonzero"
          fi

          if [[ -n "${stream_failure_reason}" ]]; then
            cat "${server_log}" >&2 || true
            cat "${client_log}" >&2 || true
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" \
              "${stream_failure_reason}"
            status=1
            continue
          fi
          if ! extracted="$(extract_results_from_logs "${client_log}" "${server_log}" \
              "${pattern}" "${transport}" "${size}")"; then
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" \
              "invalid_or_missing_result_lines"
            status=1
            continue
          fi
        elif [[ "${pattern}" == "DEALER_ROUTER_REQREP" \
             || "${pattern}" == "ROUTER_ROUTER_REQREP" ]]; then
          # PERF_MULTI_TEST_POLICY.md:379-381 / PERF_POLICY.md:483-486:
          # CLIENT_DONE ends measurement, the runner stops the server and
          # confirms its exit, and only then sends STOP to the client so the
          # queued replies never lose their completion target.
          # C reference: bindings/c/perf/run_comparison.py:2653-2658.
          # No CLIENT_READY/START barrier: the C request/reply client does not
          # use one (PERF_POLICY.md:434-436).
          mkfifo "${client_control_fifo}"
          run_multi_process "client" "${client_log}" "${server_endpoint}" "${client_control_fifo}" 1
          client_pid=$!
          exec {client_control_fd}>"${client_control_fifo}"
          if [[ "$(normalize_platform)" != "windows" ]]; then
            rm -f "${client_control_fifo}"
          fi

          reqrep_failure_reason=''
          if ! wait_for_client_done_line "${client_log}" "${size}" \
              "$(( RESULT_TIMEOUT_SECONDS * 1000 ))"; then
            reqrep_failure_reason='client_done_timeout'
          fi

          process_shutdown_ok=1
          write_control_line "${server_control_fd}" 'STOP\n'
          if ! wait_for_pid_exit_zero "${server_pid}" "${REPLIER_SERVER_GRACE_SECONDS}" \
              "${pattern} server"; then
            process_shutdown_ok=0
          fi
          try_write_control_line "${client_control_fd}" 'STOP\n' || true
          if ! wait_for_pid_exit_zero "${client_pid}" "$(shutdown_timeout_seconds)" \
              "${pattern} client"; then
            process_shutdown_ok=0
          fi
          exec {server_control_fd}>&-
          exec {client_control_fd}>&-

          if unsupported_line="$(extract_unsupported_line "${pattern}" "${transport}" "${client_log}" "${server_log}" 2>/dev/null)"; then
            print_line "${unsupported_line}"
            unsupported_count=$((unsupported_count + 1))
            expected_result_lines=$((expected_result_lines - 5))
            continue
          fi
          if [[ -n "${reqrep_failure_reason}" ]]; then
            cat "${server_log}" >&2 || true
            cat "${client_log}" >&2 || true
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" \
              "${reqrep_failure_reason}"
            status=1
            continue
          fi
          if [[ "${process_shutdown_ok}" -ne 1 ]]; then
            cat "${server_log}" >&2 || true
            cat "${client_log}" >&2 || true
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" \
              "process_exit_nonzero"
            status=1
            continue
          fi
          if ! extracted="$(extract_results_from_logs "${client_log}" "${server_log}" \
              "${pattern}" "${transport}" "${size}")"; then
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" \
              "invalid_or_missing_result_lines"
            status=1
            continue
          fi
        elif [[ "${pattern}" == "DEALER_DEALER" || "${pattern}" == "PUBSUB" ]]; then
          if [[ "${native_control_mode}" -eq 1 ]]; then
            run_multi_process "client" "${client_log}" "${server_endpoint}" "" 1
          else
            mkfifo "${client_control_fifo}"
            run_multi_process "client" "${client_log}" "${server_endpoint}" "${client_control_fifo}" 1
          fi
          client_pid=$!
          if [[ "${native_control_mode}" -eq 1 ]]; then
            exec {client_control_fd}>/dev/null
          else
            exec {client_control_fd}>"${client_control_fifo}"
            if [[ "$(normalize_platform)" != "windows" ]]; then
              rm -f "${client_control_fifo}"
            fi
          fi

          if ! wait_for_client_ready_line "${client_log}" "${READY_TIMEOUT_MS}"; then
            if unsupported_line="$(extract_unsupported_line "${pattern}" "${transport}" "${client_log}" "${server_log}" 2>/dev/null)"; then
             print_line "${unsupported_line}"
              unsupported_count=$((unsupported_count + 1))
              expected_result_lines=$((expected_result_lines - 5))
              terminate_pid "${client_pid}"
              write_control_line "${server_control_fd}" 'STOP\n'
              terminate_pid "${server_pid}"
              exec {server_control_fd}>&-
              exec {client_control_fd}>&-
              continue
            fi
            cat "${server_log}" >&2 || true
            cat "${client_log}" >&2 || true
            terminate_pid "${client_pid}"
            write_control_line "${server_control_fd}" 'STOP\n'
            terminate_pid "${server_pid}"
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" "client_ready_timeout"
            exec {server_control_fd}>&-
            exec {client_control_fd}>&-
            status=1
            continue
          fi

          write_control_line "${server_control_fd}" 'START,%s\n' "${size}"
          write_control_line "${client_control_fd}" 'START,%s\n' "${size}"

          if ! forward_one_way_phases; then
            cat "${server_log}" >&2 || true
            cat "${client_log}" >&2 || true
            write_control_line "${server_control_fd}" 'STOP\n'
            write_control_line "${client_control_fd}" 'STOP\n'
            terminate_pid "${client_pid}"
            terminate_pid "${server_pid}"
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" "phase_timeout"
            exec {server_control_fd}>&-
            exec {client_control_fd}>&-
            status=1
            continue
          fi

          if ! extracted="$(wait_for_results_from_logs \
            "${client_log}" "${server_log}" "${pattern}" "${transport}" "${size}" \
            "${CASE_TIMEOUT_SECONDS}")"; then
            if unsupported_line="$(extract_unsupported_line "${pattern}" "${transport}" "${client_log}" "${server_log}" 2>/dev/null)"; then
             print_line "${unsupported_line}"
              unsupported_count=$((unsupported_count + 1))
              expected_result_lines=$((expected_result_lines - 5))
              write_control_line "${server_control_fd}" 'STOP\n'
              terminate_pid "${client_pid}"
              terminate_pid "${server_pid}"
              exec {server_control_fd}>&-
              exec {client_control_fd}>&-
              continue
            fi
            cat "${server_log}" >&2 || true
            cat "${client_log}" >&2 || true
            write_control_line "${server_control_fd}" 'STOP\n'
            terminate_pid "${client_pid}"
            terminate_pid "${server_pid}"
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" "result_timeout"
            exec {server_control_fd}>&-
            exec {client_control_fd}>&-
            status=1
            continue
          fi

          write_control_line "${server_control_fd}" 'STOP\n'
          write_control_line "${client_control_fd}" 'STOP\n'
          process_shutdown_ok=1
          if ! wait_for_pid_exit_zero "${client_pid}" "$(shutdown_timeout_seconds)" "${pattern} client"; then
            process_shutdown_ok=0
          fi
          if ! wait_for_pid_exit_zero "${server_pid}" "$(shutdown_timeout_seconds)" "${pattern} server"; then
            process_shutdown_ok=0
          fi
          if unsupported_line="$(extract_unsupported_line "${pattern}" "${transport}" "${client_log}" "${server_log}" 2>/dev/null)"; then
             print_line "${unsupported_line}"
              unsupported_count=$((unsupported_count + 1))
              expected_result_lines=$((expected_result_lines - 5))
            exec {server_control_fd}>&-
            exec {client_control_fd}>&-
            continue
          fi
          if [[ "${process_shutdown_ok}" -ne 1 ]]; then
            cat "${server_log}" >&2 || true
            cat "${client_log}" >&2 || true
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" "process_exit_nonzero"
            status=1
            exec {server_control_fd}>&-
            exec {client_control_fd}>&-
            continue
          fi
          if ! extracted="$(extract_results_from_logs "${client_log}" "${server_log}" "${pattern}" "${transport}" "${size}")"; then
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" "invalid_or_missing_result_lines"
            status=1
            exec {server_control_fd}>&-
            exec {client_control_fd}>&-
            continue
          fi
          exec {server_control_fd}>&-
          exec {client_control_fd}>&-
        else
          if run_multi_process "client" "${client_log}" "${server_endpoint}" "" 0; then
            # PERF_POLICY.md:138-143 - stop the relay server with the C stdin
            # STOP token and require a clean exit, instead of SIGTERM.
            server_shutdown_ok=1
            write_control_line "${server_control_fd}" 'STOP\n'
            if ! wait_for_pid_exit_zero \
                "${server_pid}" "$(shutdown_timeout_seconds)" "${pattern} server"; then
              server_shutdown_ok=0
            fi
            exec {server_control_fd}>&-
            if unsupported_line="$(extract_unsupported_line "${pattern}" "${transport}" "${client_log}" "${server_log}" 2>/dev/null)"; then
           print_line "${unsupported_line}"
            unsupported_count=$((unsupported_count + 1))
            expected_result_lines=$((expected_result_lines - 5))
              continue
            fi
            if [[ "${server_shutdown_ok}" -ne 1 ]]; then
              cat "${server_log}" >&2 || true
              cat "${client_log}" >&2 || true
              record_failure "${pattern}" "${transport}" "${size}" "${run_index}" "process_exit_nonzero"
              status=1
              continue
            fi
            if ! extracted="$(extract_results_from_logs "${client_log}" "${server_log}" "${pattern}" "${transport}" "${size}")"; then
              record_failure "${pattern}" "${transport}" "${size}" "${run_index}" "invalid_or_missing_result_lines"
              status=1
              continue
            fi
          else
            write_control_line "${server_control_fd}" 'STOP\n'
            if unsupported_line="$(extract_unsupported_line "${pattern}" "${transport}" "${client_log}" "${server_log}" 2>/dev/null)"; then
          print_line "${unsupported_line}"
          unsupported_count=$((unsupported_count + 1))
          expected_result_lines=$((expected_result_lines - 5))
              terminate_pid "${server_pid}"
              exec {server_control_fd}>&-
              continue
            fi
            cat "${server_log}" >&2 || true
            cat "${client_log}" >&2 || true
            terminate_pid "${server_pid}"
            exec {server_control_fd}>&-
            record_failure "${pattern}" "${transport}" "${size}" "${run_index}" "process_exit_nonzero"
            status=1
            continue
          fi
        fi

        pattern_auto_hwm_logs+=("${server_log}" "${client_log}")
        while IFS= read -r result_line; do
          [[ -n "${result_line}" ]] || continue
          printf '%s\n' "${result_line}" >> "${metrics_file}"
          printf '%s\n' "${result_line}" >> "${RESULT_DATA_FILE}"
          result_lines=$((result_lines + 1))
        done <<< "${extracted}"
        while IFS= read -r diagnostic_line; do
          [[ -n "${diagnostic_line}" ]] && print_line "${diagnostic_line}"
        done < <(python3 - "${server_log}" "${client_log}" <<'PY'
import pathlib
import sys

for filename in sys.argv[1:]:
    for line in pathlib.Path(filename).read_text(
            encoding="utf-8", errors="replace").splitlines():
        if line.startswith(("BENCH_DIAG,", "PACED_DIAG,", "REFERENCE,",
                            "PUBSUB_CATCHUP_PROGRESS,", "PUBSUB_CATCHUP_DIAG,",
                            "PUBSUB_LATENCY_DIAG,")):
            print(line)
PY
)
        print_line "    Testing ${transport} | ${size}B:"
        while IFS= read -r table_line; do
          print_line "${table_line}"
        done < <(emit_result_row "${metrics_file}" "${pattern}")
        success_count=$((success_count + 1))
      done

      print_line "    Testing ${transport}: Done"
      if [[ "${stop_early}" -ne 1 ]] \
          && (( transport_index + 1 < ${#transports[@]} && TRANSPORT_TRANSITION_MS > 0 )); then
        print_line "    [transport cooldown ${TRANSPORT_TRANSITION_MS}ms]"
        sleep_ms "${TRANSPORT_TRANSITION_MS}"
      fi
    done

    while IFS= read -r auto_hwm_line; do
      [[ -n "${auto_hwm_line}" ]] || continue
      print_line "${auto_hwm_line}"
    done < <(emit_auto_hwm_detail_table "${pattern}" "${pattern_auto_hwm_logs[@]}")

    if [[ "${stop_early}" -ne 1 ]] \
        && (( pattern_index + 1 < ${#patterns[@]} && PATTERN_TRANSITION_MS > 0 )); then
      print_line "[pattern cooldown ${PATTERN_TRANSITION_MS}ms]"
      sleep_ms "${PATTERN_TRANSITION_MS}"
    fi
  done
done

# ITEM 1: the C multi engine (bindings/c/perf/run_comparison.py) calls
# print_effective_options("result") unconditionally after the last pattern
# and before "## Result Data" (a leading blank line precedes the header).
# Match that exactly (C print() prefixes the header with one blank line).
print_line ""
print_effective_options "result"

if [[ -s "${RESULT_DATA_FILE}" ]]; then
  print_line ""
  print_line "## Result Data"
  # C emit_result_lines iterates sorted((pattern,transport,size,metric))
  # tuples after run_comparison.py has taken statistics.median() for each
  # metric. Aggregate the collected dotnet samples by the same key and emit
  # the same sorted, current-tagged median rows.
  while IFS= read -r result_line; do
    print_line "${result_line}"
  done < <(python3 - "${RESULT_DATA_FILE}" <<'PY'
import csv
import statistics
import sys
from collections import defaultdict

rows = defaultdict(list)
invalid = {}
with open(sys.argv[1], encoding="utf-8", errors="replace") as fh:
    for row in csv.reader(fh):
        if len(row) != 7 or row[0] != "RESULT":
            continue
        pattern, transport, size, metric, value = (
            row[2], row[3], row[4], row[5], row[6]
        )
        try:
            size_i = int(size)
            key = (pattern, transport, size_i, metric)
            if value.startswith("invalid:"):
                invalid.setdefault(key, value)
                continue
            value_f = float(value)
        except ValueError:
            continue
        rows[key].append(value_f)
for key in sorted(rows.keys() | invalid.keys()):
    pattern, transport, size, metric = key
    if key in invalid:
        print(f"RESULT,current,{pattern},{transport},{size},{metric},{invalid[key]}")
        continue
    precision = 6 if metric.startswith("latency") else 3
    value = statistics.median(rows[key])
    print(f"RESULT,current,{pattern},{transport},{size},{metric},{value:.{precision}f}")
PY
)
fi
if [[ "${result_lines}" -eq "${expected_result_lines}" ]]; then
  completion_status="complete"
else
  completion_status="partial"
  status=1
fi
print_completion_section "${completion_status}" "${expected_result_lines}" "${result_lines}" \
  "${success_count}" "${unsupported_count}" "${skip_count}" "${failure_count}"
# ITEM 1: C multi "## Failures" lines are
#   - <PATTERN> current <transport> <size>B: <reason>
# sorted by (pattern, transport, size, reason), unique. Match that exactly
# instead of the generic key=value failures section.
if [[ "${failure_count}" -gt 0 && -s "${FAILURES_FILE}" ]]; then
  print_line ""
  print_line "## Failures"
  while IFS= read -r failure_line; do
    print_line "${failure_line}"
  done < <(python3 - "${FAILURES_FILE}" <<'PY'
import csv, sys
seen = set()
items = []
with open(sys.argv[1], encoding="utf-8", errors="replace") as fh:
    for row in csv.reader(fh):
        if len(row) < 5:
            continue
        pattern, transport, size, _run, reason = row[0], row[1], row[2], row[3], row[4]
        key = (pattern, transport, size, reason)
        if key in seen:
            continue
        seen.add(key)
        try:
            size_i = int(size)
        except ValueError:
            size_i = 0
        items.append((pattern, transport, size_i, size, reason))
for pattern, transport, _si, size, reason in sorted(
    items, key=lambda x: (x[0], x[1], x[2], x[4])
):
    print(f"- {pattern} current {transport} {size}B: {reason}")
PY
)
fi

# C prints "\nSaved result file:" (leading blank line before the line).
print_line ""
print_line "Saved result file: ${REPORT} (status=${completion_status})"
SHOW_TOTAL_TIME=1
exit "${status}"
