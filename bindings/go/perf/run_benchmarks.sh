#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_DIR="$(cd "${ROOT_DIR}/../.." && pwd)"
cd "${ROOT_DIR}"

export GOCACHE="${GOCACHE:-/tmp/zlink-go-cache}"
export GOTMPDIR="${GOTMPDIR:-/tmp/zlink-go-tmp}"
mkdir -p "${GOCACHE}" "${GOTMPDIR}"

# Resolve the SONAME from the binding package header so another workstream's
# root VERSION cannot redirect this runner to a different native payload.
CORE_VERSION="$(sed -n 's/^#define ZLINK_VERSION_MAJOR //p' "${ROOT_DIR}/include/zlink.h" | head -n1).$(sed -n 's/^#define ZLINK_VERSION_MINOR //p' "${ROOT_DIR}/include/zlink.h" | head -n1).$(sed -n 's/^#define ZLINK_VERSION_PATCH //p' "${ROOT_DIR}/include/zlink.h" | head -n1)"

# --core-version selects the verified release runtime instead of the current
# workspace Core (bindings/go/native, the default). Mirrors bindings/c/perf.
CORE_VERSION_OPTION=""
SCRIPT_ARGUMENTS=("$@")
for ((argument_index = 0; argument_index < ${#SCRIPT_ARGUMENTS[@]}; ++argument_index)); do
  case "${SCRIPT_ARGUMENTS[argument_index]}" in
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
GO_NATIVE_DIR_OVERRIDE=""
CORE_REVISION="unknown"
CORE_BUILD_TYPE="unknown"
if [[ "${ZLINK_CORE_SOURCE}" == "release" ]]; then
  source "${REPO_DIR}/bindings/tools/local_core_runtime.sh"
  CORE_VERSION="${ZLINK_CORE_VERSION}"
  GO_NATIVE_DIR_OVERRIDE="${ZLINK_CORE_PACKAGE_PREFIX}/lib"
  CORE_REVISION="$(sed -n 's/^[[:space:]]*"revision":[[:space:]]*"\([^"]*\)".*/\1/p' "${core_manifest}" | head -n1)"
  CORE_REVISION="${CORE_REVISION:-unknown}"
else
  CORE_REVISION="$(git -C "${REPO_DIR}/core" rev-parse HEAD 2>/dev/null || printf 'unknown')"
  if [[ "${CORE_REVISION}" != "unknown" && -n "$(git -C "${REPO_DIR}/core" status --porcelain)" ]]; then
    CORE_REVISION+="-dirty"
  fi
fi

PERF_REPORT_PY="${REPO_DIR}/bindings/python/perf/perf_report.py"
TOTAL_TIME_ENABLED=0

print_total_time() {
  local status="${1:-0}"
  if [[ "${TOTAL_TIME_ENABLED}" -ne 1 ]]; then
    return
  fi
  local elapsed
  elapsed=$(($(date +%s) - START_SECONDS))
  echo "Total benchmark time: ${elapsed}s (${elapsed}s, exit=${status})"
}
PATTERN="ALL"
DURATION="${PERF_SINGLE_DURATION_SECONDS:-5}"
BATCH="${PERF_SINGLE_BATCH:-}"
TRANSPORT_TRANSITION_MS="${PERF_TRANSPORT_TRANSITION_MS:-3000}"
PART_COUNT="${PERF_PART_COUNT:-2}"
MSG_SIZES="${PERF_MSG_SIZES:-64,256,1024,4096,16384,65536}"
TRANSPORTS="${PERF_TRANSPORTS:-}"
RUNS="1"
SMOKE=0
RESULTS_DIR="${SCRIPT_DIR}/results/single/report"
RESULTS_TAG=""
OUTPUT_FILE=""
BUILD_DIR="${SCRIPT_DIR}/build/single"
REUSE_BUILD=0
CLEAN_BUILD=0
PIN_CPU="off"
IO_THREADS=""
HWM=""
SEND_HWM=""
RECV_HWM=""
SNDBUF=""
RCVBUF=""
MONITOR_HWM_BYTES=""

cleanup_report_dir() {
  local dir="$1"
  local max_files="100"
  mkdir -p "${dir}"
  mapfile -t existing < <(find "${dir}" -maxdepth 1 -type f -name 'perf_go_single_*.txt' | sort)
  while [[ "${#existing[@]}" -ge "${max_files}" ]]; do
    rm -f "${existing[0]}"
    existing=("${existing[@]:1}")
  done
}

resolve_results_dir() {
  local dir="$1"
  case "${dir}" in
    */single/report|*/report)
      echo "${dir}"
      ;;
    *)
      echo "${dir}/single/report"
      ;;
  esac
}

sleep_millis() {
  local millis="${1:-0}"
  if [[ ! "${millis}" =~ ^[0-9]+$ || "${millis}" -eq 0 ]]; then
    return
  fi
  sleep "$((millis / 1000)).$(printf '%03d' "$((millis % 1000))")"
}

is_uint() {
  [[ "${1:-}" =~ ^[0-9]+$ ]]
}

is_positive_uint() {
  local value="${1:-}"
  is_uint "${value}" && (( 10#${value} > 0 ))
}

go_gomaxprocs_floor4() {
  local value="${1:-}"
  if is_positive_uint "${value}"; then
    local numeric=$((10#${value}))
    if (( numeric > 4 )); then
      printf '%s\n' "${numeric}"
      return
    fi
  fi
  printf '4\n'
}

validate_go_gomaxprocs() {
  local source="$1"
  local value="${2:-}"
  if ! is_positive_uint "${value}"; then
    echo "Error: ${source} must be a positive integer for Go perf runs." >&2
    exit 1
  fi
}

usage() {
  cat <<'USAGE'
Usage: bindings/go/perf/run_benchmarks.sh [options]

Options:
  --pattern NAME
  --duration N            Active seconds (default: 5).
  --batch N               Messages per batch. Overrides PERF_SINGLE_BATCH.
                          See doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 for defaults.
                          Actual batches appear in the report's Socket Options.
  --part-count N          Application frame count per measured message (1 or 2; default: 2).
  --msg-sizes LIST
  --transports LIST
  --runs N
  --smoke
  --results-dir PATH
  --results-tag NAME
  --output PATH
  --build-dir PATH
  --reuse-build
  --clean-build
  --pin-cpu
  --io-threads N
  --hwm N                 Debug send/receive HWM fallback (default: 0).
  --send-hwm N            Debug send HWM (defaults to --hwm).
  --recv-hwm N            Debug receive HWM (defaults to --hwm).
  --buf SIZE              Debug OS buffer fallback (-1; Go has no public override).
  --sndbuf SIZE
  --rcvbuf SIZE
  --sndtimeo N
  --rcvtimeo N
  --send-timeout-ms N
  --recv-timeout-ms N
  --monitor-hwm-bytes N
  --core-version VERSION      Download and use the specified released Core version.
  -h, --help

Notes:
  - Transport cooldown: doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1.
  - Supported single patterns: PAIR,PUBSUB,DEALER_DEALER,DEALER_ROUTER,ROUTER_ROUTER,DEALER_ROUTER_REQREP,ROUTER_ROUTER_REQREP
  - Each case runs on one application thread with HWM 0 by default.
    After ready (and PUBSUB settle), warmup uses the same batches.
    Only valid receives or reply completions within the active window count.
    The last batch finishes before exit.
  - Debug socket overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1.
  - If GOMAXPROCS is unset, PERF_GO_GOMAXPROCS is an explicit positive-integer override.
    Otherwise --io-threads/PERF_IO_THREADS derives Go scheduler parallelism
    with a minimum of 4.
  - by default the current workspace Core (bindings/go/native) is used; pass
    --core-version to fetch and use a released Core runtime instead.
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --pattern) PATTERN="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --batch) BATCH="$2"; shift 2 ;;
    --part-count) PART_COUNT="$2"; shift 2 ;;
    --msg-sizes) MSG_SIZES="$2"; shift 2 ;;
    --transports) TRANSPORTS="$2"; shift 2 ;;
    --runs) RUNS="$2"; shift 2 ;;
    --smoke) SMOKE=1; shift ;;
    --results-dir) RESULTS_DIR="$2"; shift 2 ;;
    --results-tag) RESULTS_TAG="$2"; shift 2 ;;
    --output) OUTPUT_FILE="$2"; shift 2 ;;
    --build-dir)
      BUILD_DIR="$2"
      shift 2 ;;
    --io-threads)
      IO_THREADS="$2"
      shift 2 ;;
    --hwm)
      HWM="$2"
      shift 2 ;;
    --send-hwm)
      SEND_HWM="$2"
      shift 2 ;;
    --recv-hwm)
      RECV_HWM="$2"
      shift 2 ;;
    --buf)
      SNDBUF="$2"
      RCVBUF="$2"
      shift 2 ;;
    --sndbuf)
      SNDBUF="$2"
      shift 2 ;;
    --rcvbuf)
      RCVBUF="$2"
      shift 2 ;;
    --sndtimeo|--send-timeout-ms)
      if (( $# < 2 )); then echo "Error: $1 requires milliseconds." >&2; exit 1; fi
      SNDTIMEO_MS="${2-}"
      shift 2 ;;
    --rcvtimeo|--recv-timeout-ms)
      if (( $# < 2 )); then echo "Error: $1 requires milliseconds." >&2; exit 1; fi
      RCVTIMEO_MS="${2-}"
      shift 2 ;;
    --monitor-hwm-bytes)
      MONITOR_HWM_BYTES="$2"
      shift 2 ;;
    --core-version)
      shift 2 ;;
    --core-version=*)
      shift ;;
    --reuse-build)
      REUSE_BUILD=1
      shift ;;
    --clean-build)
      CLEAN_BUILD=1
      shift ;;
    --pin-cpu)
      PIN_CPU="on"
      shift ;;
    *)
      echo "Error: unknown option $1" >&2
      exit 1 ;;
  esac
done

if ! is_positive_uint "${DURATION}"; then
  echo "Error: active duration must be a positive integer." >&2
  exit 1
fi
DURATION="$((10#${DURATION}))"
if ! is_positive_uint "${RUNS}"; then
  echo "Error: --runs must be a positive integer." >&2
  exit 1
fi
RUNS="$((10#${RUNS}))"
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1 defines the per-case process timeout.
DEFAULT_TIMEOUT_SECONDS="$((DURATION * 6 + 15))"
if (( DEFAULT_TIMEOUT_SECONDS < 30 )); then
  DEFAULT_TIMEOUT_SECONDS=30
fi
TIMEOUT_SECONDS="${PERF_SINGLE_TIMEOUT_SECONDS:-${DEFAULT_TIMEOUT_SECONDS}}"
if ! is_positive_uint "${TIMEOUT_SECONDS}"; then
  echo "Error: PERF_SINGLE_TIMEOUT_SECONDS must be a positive integer." >&2
  exit 1
fi
TIMEOUT_SECONDS="$((10#${TIMEOUT_SECONDS}))"
if ! is_uint "${TRANSPORT_TRANSITION_MS}"; then
  echo "Error: PERF_TRANSPORT_TRANSITION_MS must be a non-negative integer." >&2
  exit 1
fi
TRANSPORT_TRANSITION_MS="$((10#${TRANSPORT_TRANSITION_MS}))"
SINGLE_POLICY_SOURCE="${SCRIPT_DIR}/single/perf_main.go"
SINGLE_WARMUP_MS="$(sed -nE 's/^[[:space:]]*singleWarmupMS[[:space:]]*=[[:space:]]*([0-9]+)$/\1/p' "${SINGLE_POLICY_SOURCE}")"
SINGLE_WS_TO_INPROC_COOLDOWN_MS="$(sed -nE 's/^const singleWsToInprocCooldownMS[[:space:]]*=[[:space:]]*([0-9]+)$/\1/p' "${SINGLE_POLICY_SOURCE}")"
if ! is_positive_uint "${SINGLE_WARMUP_MS}" || ! is_positive_uint "${SINGLE_WS_TO_INPROC_COOLDOWN_MS}"; then
  echo "Error: could not read single policy constants from ${SINGLE_POLICY_SOURCE}." >&2
  exit 1
fi
DEFAULT_SOCKET_TIMEOUT_MS="$(sed -nE 's/^const singleSocketTimeoutMS[[:space:]]*=[[:space:]]*([0-9]+)$/\1/p' "${SINGLE_POLICY_SOURCE}")"
if ! is_positive_uint "${DEFAULT_SOCKET_TIMEOUT_MS}"; then
  echo "Error: could not read the default socket timeout from Go." >&2
  exit 1
fi
export PERF_SINGLE_BATCH="${BATCH}"

if [[ "${PART_COUNT}" != "1" && "${PART_COUNT}" != "2" ]]; then
  echo "Error: --part-count must be 1 or 2." >&2
  exit 1
fi
export PERF_PART_COUNT="${PART_COUNT}"

if [[ "${REUSE_BUILD}" -eq 1 && "${CLEAN_BUILD}" -eq 1 ]]; then
  echo "Error: --reuse-build and --clean-build are mutually exclusive." >&2
  exit 1
fi
if [[ "${SMOKE}" -eq 1 && -n "${OUTPUT_FILE}" ]]; then
  echo "Error: --smoke cannot be combined with --output." >&2
  exit 1
fi
if [[ -n "${MONITOR_HWM_BYTES}" ]] && ! is_uint "${MONITOR_HWM_BYTES}"; then
  echo "Error: --monitor-hwm-bytes must be a non-negative integer." >&2
  exit 1
fi

if [[ -n "${HWM}" ]]; then
  export PERF_SINGLE_HWM="${HWM}"
fi
if [[ -n "${IO_THREADS}" ]]; then
  export PERF_IO_THREADS="${IO_THREADS}"
fi
if [[ -n "${SEND_HWM}" ]]; then
  export PERF_SINGLE_SNDHWM="${SEND_HWM}"
fi
if [[ -n "${RECV_HWM}" ]]; then
  export PERF_SINGLE_RCVHWM="${RECV_HWM}"
fi
if [[ -n "${SNDBUF}" ]]; then
  export PERF_SINGLE_SNDBUF="${SNDBUF}"
fi
if [[ -n "${RCVBUF}" ]]; then
  export PERF_SINGLE_RCVBUF="${RCVBUF}"
fi
export PERF_SINGLE_SNDTIMEO_MS="${SNDTIMEO_MS-${PERF_SINGLE_SNDTIMEO_MS:-${DEFAULT_SOCKET_TIMEOUT_MS}}}"
export PERF_SINGLE_RCVTIMEO_MS="${RCVTIMEO_MS-${PERF_SINGLE_RCVTIMEO_MS:-${DEFAULT_SOCKET_TIMEOUT_MS}}}"
export PERF_SINGLE_PUBSUB_RCVTIMEO_MS="${PERF_SINGLE_PUBSUB_RCVTIMEO_MS:-${PERF_SINGLE_RCVTIMEO_MS}}"
for name in PERF_SINGLE_SNDTIMEO_MS PERF_SINGLE_RCVTIMEO_MS PERF_SINGLE_PUBSUB_RCVTIMEO_MS; do
  value="${!name}"
  if [[ ! "${value}" =~ ^0*[0-9]{1,10}$ ]] || ! (( 10#${value} >= 1 && 10#${value} <= 2147483647 )); then
    echo "Error: ${name} must be a positive integer in milliseconds within the socket option range." >&2
    exit 1
  fi
  printf -v "${name}" '%d' "$((10#${value}))"
done
if [[ -n "${MONITOR_HWM_BYTES}" ]]; then
  export PERF_MONITOR_HWM_BYTES="${MONITOR_HWM_BYTES}"
fi
if [[ -n "${GOMAXPROCS:-}" ]]; then
  validate_go_gomaxprocs "GOMAXPROCS" "${GOMAXPROCS}"
else
  if [[ -n "${PERF_GO_GOMAXPROCS:-}" ]]; then
    validate_go_gomaxprocs "PERF_GO_GOMAXPROCS" "${PERF_GO_GOMAXPROCS}"
    export GOMAXPROCS="${PERF_GO_GOMAXPROCS}"
  elif is_positive_uint "${IO_THREADS}"; then
    export GOMAXPROCS="$(go_gomaxprocs_floor4 "${IO_THREADS}")"
  elif is_positive_uint "${PERF_IO_THREADS:-}"; then
    export GOMAXPROCS="$(go_gomaxprocs_floor4 "${PERF_IO_THREADS}")"
  else
    export GOMAXPROCS="4"
  fi
fi

case "$(uname -s)" in
  Linux*) PLATFORM="linux" ;;
  Darwin*) PLATFORM="macos" ;;
  *) PLATFORM="windows" ;;
esac

GO_SINGLE_BIN="${BUILD_DIR}/perf_single"

build_go_perf_binary() {
  if [[ "${CLEAN_BUILD}" -eq 1 ]]; then
    rm -rf "${BUILD_DIR}"
  fi
  mkdir -p "${BUILD_DIR}"
  if [[ "${REUSE_BUILD}" -eq 1 ]]; then
    if [[ ! -x "${GO_SINGLE_BIN}" ]]; then
      echo "existing Go single perf binary not found for --reuse-build: ${GO_SINGLE_BIN}" >&2
      exit 1
    fi
    return
  fi
  local build_dir
  build_dir="$(cd "${BUILD_DIR}" && pwd)"
  go -C "${SCRIPT_DIR}" build -o "${build_dir}/${GO_SINGLE_BIN##*/}" ./single
}

run_go_perf() {
  local command=("${GO_SINGLE_BIN}" "$@")
  if [[ "${PIN_CPU}" == "on" ]]; then
    if [[ "$(uname -s)" != Linux* ]] || ! command -v taskset >/dev/null 2>&1; then
      echo "Error: --pin-cpu requires taskset on Linux" >&2
      return 1
    fi
    command=(taskset -c 0 "${command[@]}")
  fi
  if command -v timeout >/dev/null 2>&1; then
    timeout "${TIMEOUT_SECONDS}s" "${command[@]}"
  else
    python3 -c '
import subprocess
import sys

try:
    sys.exit(subprocess.run(sys.argv[2:], timeout=int(sys.argv[1])).returncode)
except subprocess.TimeoutExpired:
    sys.exit(124)
' "${TIMEOUT_SECONDS}" "${command[@]}"
  fi
}

prepare_core_runtime() {
  local native_dir
  if [[ -n "${GO_NATIVE_DIR_OVERRIDE}" ]]; then
    native_dir="${GO_NATIVE_DIR_OVERRIDE}"
  else
    native_dir="${ZLINK_GO_NATIVE_DIR:-${ROOT_DIR}/native}"
    if [[ ! -f "${native_dir}/libzlink.so.${CORE_VERSION}" && ! -f "${native_dir}/libzlink.dylib" ]]; then
      case "${PLATFORM}:$(uname -m)" in
        linux:x86_64|linux:amd64) native_dir="${native_dir}/linux-x86_64" ;;
        linux:aarch64|linux:arm64) native_dir="${native_dir}/linux-aarch64" ;;
        macos:x86_64|macos:amd64) native_dir="${native_dir}/darwin-x86_64" ;;
        macos:arm64|macos:aarch64) native_dir="${native_dir}/darwin-aarch64" ;;
        *) echo "unsupported Go package platform: ${PLATFORM}:$(uname -m)" >&2; exit 1 ;;
      esac
    fi
  fi
  local runtime="${native_dir}/libzlink.dylib"
  if [[ "${PLATFORM}" == "linux" ]]; then
    runtime="${native_dir}/libzlink.so.${CORE_VERSION}"
  fi
  if [[ ! -f "${runtime}" ]]; then
    echo "Go package runtime not found: ${runtime}" >&2
    echo "Set ZLINK_GO_NATIVE_DIR to an extracted package runtime directory." >&2
    exit 1
  fi
  local runtime_sha
  if command -v sha256sum >/dev/null 2>&1; then
    runtime_sha="$(sha256sum "${runtime}" | awk '{print $1}')"
  else
    runtime_sha="$(shasum -a 256 "${runtime}" | awk '{print $1}')"
  fi
  echo "Go package runtime: ${runtime}"
  echo "Go package runtime sha256: ${runtime_sha}"
  PERF_CORE_RUNTIME_PATH="$(readlink -f "${runtime}" 2>/dev/null || printf '%s' "${runtime}")"
  export PERF_CORE_RUNTIME_PATH
  if [[ "${ZLINK_CORE_SOURCE}" == "local" ]]; then
    # A copied package runtime has no CMake cache. A runtime linked directly
    # from a build has one next to it or above the lib directory.
    local cmake_dir="${PERF_CORE_RUNTIME_PATH%/*}"
    if [[ "${cmake_dir##*/}" == "lib" && ! -f "${cmake_dir}/CMakeCache.txt" ]]; then
      cmake_dir="${cmake_dir%/*}"
    fi
    if [[ -f "${cmake_dir}/CMakeCache.txt" ]]; then
      CORE_BUILD_TYPE="$(sed -n 's/^CMAKE_BUILD_TYPE:STRING=//p' "${cmake_dir}/CMakeCache.txt")"
      CORE_BUILD_TYPE="${CORE_BUILD_TYPE:-unknown}"
    fi
  fi
  export LIBRARY_PATH="${native_dir}${LIBRARY_PATH:+:${LIBRARY_PATH}}"
  export LD_LIBRARY_PATH="${native_dir}${LD_LIBRARY_PATH:+:${LD_LIBRARY_PATH}}"
}

TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
TAG_SUFFIX=""
if [[ -n "${RESULTS_TAG}" ]]; then
  TAG_SUFFIX="_${RESULTS_TAG}"
fi
RESULTS_DIR="$(resolve_results_dir "${RESULTS_DIR}")"
if [[ "${SMOKE}" -eq 0 ]]; then
  RESULTS_FILE="${RESULTS_DIR}/perf_go_single_${PLATFORM}_${TIMESTAMP}${TAG_SUFFIX}.txt"
  mkdir -p "${RESULTS_DIR}"
  cleanup_report_dir "${RESULTS_DIR}"
fi
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/zlink-go-single.XXXXXX")"
METRICS_FILE="${TMP_DIR}/metrics.csv"
CASES_FILE="${TMP_DIR}/cases.csv"
SOCKET_OPTIONS_FILE="${TMP_DIR}/socket-options.csv"
touch "${METRICS_FILE}" "${CASES_FILE}" "${SOCKET_OPTIONS_FILE}"
if [[ "${SMOKE}" -eq 1 ]]; then
  RESULTS_FILE="${TMP_DIR}/smoke-report.txt"
fi
cleanup() {
  local status=$?
  rm -rf "${TMP_DIR}"
  print_total_time "${status}"
}
trap cleanup EXIT

IFS=',' read -r -a SIZES <<< "${MSG_SIZES}"
if [[ "${PATTERN^^}" == "ALL" ]]; then
  PATTERNS=(PAIR PUBSUB DEALER_DEALER DEALER_ROUTER ROUTER_ROUTER DEALER_ROUTER_REQREP ROUTER_ROUTER_REQREP)
else
  IFS=',' read -r -a PATTERNS <<< "${PATTERN^^}"
fi

BASE_TRANSPORTS=(tcp tls ws wss inproc ipc)
if [[ -n "${TRANSPORTS}" ]]; then
  if [[ "${TRANSPORTS}" == *, ]]; then
    echo "Error: transport list has an empty entry." >&2
    exit 1
  fi
  IFS=',' read -r -a REQUESTED_TRANSPORTS <<< "${TRANSPORTS,,}"
  SELECTED_TRANSPORTS=()
  for transport in "${REQUESTED_TRANSPORTS[@]}"; do
    if [[ ! "${transport}" =~ ^[a-z]+$ || " ${BASE_TRANSPORTS[*]} " != *" ${transport} "* ]]; then
      echo "Error: unknown single benchmark transport: ${transport}" >&2
      exit 1
    fi
    if [[ " ${SELECTED_TRANSPORTS[*]} " != *" ${transport} "* ]]; then
      SELECTED_TRANSPORTS+=("${transport}")
    fi
  done
else
  SELECTED_TRANSPORTS=("${BASE_TRANSPORTS[@]}")
fi

PLAN=()
runnable_indices=()
case_status=()
case_reason=()
case_runs=()
declare -A planned=()
for pattern in "${PATTERNS[@]}"; do
  for transport in "${SELECTED_TRANSPORTS[@]}"; do
    for size in "${SIZES[@]}"; do
      if ! is_positive_uint "${size}"; then
        echo "Error: message sizes must be positive integers." >&2
        exit 1
      fi
      key="${pattern},${transport},$((10#${size}))"
      if [[ -z "${planned[${key}]:-}" ]]; then
        index="${#PLAN[@]}"
        PLAN+=("${key}")
        planned[${key}]=1
        if [[ "${PLATFORM}" == "windows" && "${transport}" == "ipc" ]]; then
          case_status[index]="skip"
          case_reason[index]="SKIP: Windows IPC"
          case_runs[index]="${RUNS}"
        else
          runnable_indices+=("${index}")
        fi
      fi
    done
  done
done
if (( ${#PLAN[@]} == 0 )); then
  echo "Error: the single benchmark plan is empty." >&2
  exit 1
fi

PERF_CORE_RUNTIME_PATH=""
if (( ${#runnable_indices[@]} > 0 )); then
  prepare_core_runtime
  build_go_perf_binary
fi
START_SECONDS="$(date +%s)"
TOTAL_TIME_ENABLED=1

case_metrics() {
  local key="$1"
  local run="$2"
  awk -F, -v key="${key}" -v run="${run}" '
    NF == 7 && $1 == "RESULT" && $2 == "current" && ($3 "," $4 "," $5) == key &&
      $6 ~ /^(throughput|bandwidth|latency|latency_p95|latency_p99)$/ {
        if (seen[$6]++) duplicate = 1
        print key "," run "," $6 "," $7
        count++
      }
    END { if (count != 5 || duplicate) exit 1 }
  ' "$3"
}

previous_transport=""
for ((run = 1; run <= RUNS; run++)); do
  for index in "${runnable_indices[@]}"; do
    key="${PLAN[index]}"
    IFS=',' read -r pattern transport size <<< "${key}"
    if [[ -n "${previous_transport}" && "${previous_transport}" != "${transport}" ]]; then
      cooldown_ms="${TRANSPORT_TRANSITION_MS}"
      if [[ "${transport}" == "inproc" && ( "${previous_transport}" == "ws" || "${previous_transport}" == "wss" ) ]] &&
         (( cooldown_ms < SINGLE_WS_TO_INPROC_COOLDOWN_MS )); then
        cooldown_ms="${SINGLE_WS_TO_INPROC_COOLDOWN_MS}"
      fi
      sleep_millis "${cooldown_ms}"
    fi
    previous_transport="${transport}"

    case_rc=0
    run_go_perf \
      --pattern "${pattern}" --transport "${transport}" --msg-size "${size}" --duration "${DURATION}" \
      > "${TMP_DIR}/case.out" 2> "${TMP_DIR}/case.err" || case_rc=$?
    awk -v prefix="${key},${run}," '/^SOCKET_OPTIONS(,|$)/ { print prefix $0 }' \
      "${TMP_DIR}/case.err" >> "${SOCKET_OPTIONS_FILE}"

    reason=""
    if grep -q '^UNSUPPORTED,' "${TMP_DIR}/case.out"; then
      status="unsupported"
    elif (( case_rc == 124 )); then
      status="fail"
      reason="timeout"
    elif (( case_rc != 0 )); then
      status="fail"
      reason="exit ${case_rc}"
    elif grep -q '^SKIP,' "${TMP_DIR}/case.out"; then
      status="skip"
      reason="skip"
    elif metrics="$(case_metrics "${key}" "${run}" "${TMP_DIR}/case.out")"; then
      status="success"
      printf '%s\n' "${metrics}" >> "${TMP_DIR}/metrics-${index}.csv"
    else
      status="fail"
      reason="incomplete_result_lines"
    fi

    case_runs[index]="${run}"
    previous_status="${case_status[index]:-}"
    if [[ "${previous_status}" != "fail" ]]; then
      if [[ -n "${previous_status}" && "${previous_status}" != "${status}" && "${status}" != "fail" ]]; then
        status="fail"
        reason="inconsistent_run_status"
      fi
      case_status[index]="${status}"
      case_reason[index]="${reason}"
    fi
    if [[ "${PERF_FAIL_FAST:-0}" == "1" && "${case_status[index]}" == "fail" ]]; then
      break 2
    fi
  done
done

for index in "${!PLAN[@]}"; do
  status="${case_status[index]:-fail}"
  reason="${case_reason[index]:-}"
  if (( ${case_runs[index]:-0} < RUNS )) && [[ "${status}" != "fail" || -z "${reason}" ]]; then
    status="fail"
    reason="not_run"
  fi
  printf '%s,%s,%s\n' "${PLAN[index]}" "${status}" "${reason}" >> "${CASES_FILE}"
  if [[ "${status}" == "success" ]]; then
    cat "${TMP_DIR}/metrics-${index}.csv" >> "${METRICS_FILE}"
  fi
done

pin_cpu=0
if [[ "${PIN_CPU}" == "on" ]]; then
  pin_cpu=1
fi
socket_overrides=()
if [[ "${PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES:-0}" == "1" ]]; then
  socket_overrides=(
    --allow-manual-socket-overrides
    --hwm "${PERF_SINGLE_HWM:-0}"
    --send-hwm "${PERF_SINGLE_SNDHWM:-}" --recv-hwm "${PERF_SINGLE_RCVHWM:-}"
    --sndbuf "${PERF_SINGLE_SNDBUF:-}" --rcvbuf "${PERF_SINGLE_RCVBUF:-}"
  )
fi
selected_transports_csv="$(IFS=','; printf '%s' "${SELECTED_TRANSPORTS[*]}")"
effective_patterns_csv="$(IFS=','; printf '%s' "${PATTERNS[*]}")"
PERF_CORE_SOURCE="${ZLINK_CORE_SOURCE}" PERF_CORE_VERSION="${CORE_VERSION}" \
  PERF_CORE_RUNTIME="${PERF_CORE_RUNTIME_PATH:-unknown}" \
  python3 "${PERF_REPORT_PY}" render-single \
    --metrics "${METRICS_FILE}" --cases "${CASES_FILE}" --socket-options "${SOCKET_OPTIONS_FILE}" \
    --report "${RESULTS_FILE}" --output "${OUTPUT_FILE}" --results-tag "${RESULTS_TAG}" \
    --lang go --patterns "${effective_patterns_csv}" --transports "${selected_transports_csv}" \
    --msg-sizes "${MSG_SIZES}" --runs "${RUNS}" --duration "${DURATION}" \
    --sndtimeo-ms "${PERF_SINGLE_SNDTIMEO_MS}" --rcvtimeo-ms "${PERF_SINGLE_RCVTIMEO_MS}" \
    --pubsub-rcvtimeo-ms "${PERF_SINGLE_PUBSUB_RCVTIMEO_MS}" --timeout-seconds "${TIMEOUT_SECONDS}" \
    --build-type "${CORE_BUILD_TYPE}" --core-revision "${CORE_REVISION}" \
    --warmup-ms "${SINGLE_WARMUP_MS}" --batch "${BATCH}" --pin-cpu "${pin_cpu}" \
    --io-threads "${PERF_IO_THREADS:-1}" --fail-fast "${PERF_FAIL_FAST:-0}" \
    --elapsed-seconds "$(($(date +%s) - START_SECONDS))" "${socket_overrides[@]}"
