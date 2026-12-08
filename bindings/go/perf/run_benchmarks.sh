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
if [[ "${ZLINK_CORE_SOURCE}" == "release" ]]; then
  source "${REPO_DIR}/bindings/tools/local_core_runtime.sh"
  CORE_VERSION="${ZLINK_CORE_VERSION}"
  GO_NATIVE_DIR_OVERRIDE="${ZLINK_CORE_PACKAGE_PREFIX}/lib"
fi

PERF_REPORT_PY="${SCRIPT_DIR}/perf_report.py"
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
SNDTIMEO_MS=""
RCVTIMEO_MS=""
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
      SNDTIMEO_MS="$2"
      shift 2 ;;
    --rcvtimeo|--recv-timeout-ms)
      RCVTIMEO_MS="$2"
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
DEFAULT_TIMEOUT_SECONDS="$((DURATION * 6 + 15))"
if (( DEFAULT_TIMEOUT_SECONDS < 30 )); then
  DEFAULT_TIMEOUT_SECONDS=30
fi
TIMEOUT_SECONDS="${PERF_SINGLE_TIMEOUT_SECONDS:-${DEFAULT_TIMEOUT_SECONDS}}"
if ! is_positive_uint "${TIMEOUT_SECONDS}"; then
  echo "Error: PERF_SINGLE_TIMEOUT_SECONDS must be a positive integer." >&2
  exit 1
fi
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
if [[ -n "${SNDTIMEO_MS}" ]]; then
  export PERF_SINGLE_SNDTIMEO_MS="${SNDTIMEO_MS}"
fi
if [[ -n "${RCVTIMEO_MS}" ]]; then
  export PERF_SINGLE_RCVTIMEO_MS="${RCVTIMEO_MS}"
fi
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
prepare_core_runtime
build_go_perf_binary
START_SECONDS="$(date +%s)"
TOTAL_TIME_ENABLED=1
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/zlink-go-single.XXXXXX")"
RAW_RESULTS_FILE="${TMP_DIR}/result_data.log"
: > "${RAW_RESULTS_FILE}"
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
if [[ "${PATTERN}" == "ALL" ]]; then
	PATTERNS=("PAIR" "PUBSUB" "DEALER_DEALER" "DEALER_ROUTER" "ROUTER_ROUTER" "DEALER_ROUTER_REQREP" "ROUTER_ROUTER_REQREP")
else
  IFS=',' read -r -a PATTERNS <<< "${PATTERN}"
fi

if [[ -n "${TRANSPORTS}" ]]; then
  IFS=',' read -r -a XPORTS_FILTER <<< "${TRANSPORTS}"
else
  XPORTS_FILTER=()
fi

pattern_transports() {
  local base=(tcp tls ws wss inproc)
  if [[ "${PLATFORM}" != "windows" ]]; then
    base+=(ipc)
  fi
  if [[ "${#XPORTS_FILTER[@]}" -eq 0 ]]; then
    echo "${base[*]}"
    return
  fi
  local selected=() candidate supported seen=" "
  for candidate in "${XPORTS_FILTER[@]}"; do
    supported=0
    local allowed
    for allowed in "${base[@]}"; do
      [[ "${candidate}" == "${allowed}" ]] && supported=1 && break
    done
    if (( supported == 1 )) && [[ "${seen}" != *" ${candidate} "* ]]; then
      selected+=("${candidate}")
      seen+="${candidate} "
    fi
  done
  echo "${selected[*]}"
}

transport_enabled() {
  local transport="$1"
  if [[ "${#XPORTS_FILTER[@]}" -eq 0 ]]; then
    return 0
  fi
  local candidate
  for candidate in "${XPORTS_FILTER[@]}"; do
    if [[ "${candidate}" == "${transport}" ]]; then
      return 0
    fi
  done
  return 1
}

join_by() {
  local delim="$1"
  shift
  local first=1
  local item
  for item in "$@"; do
    if [[ "${first}" -eq 1 ]]; then
      printf '%s' "${item}"
      first=0
    else
      printf '%s%s' "${delim}" "${item}"
    fi
  done
}

resolve_single_effective_transports() {
  declare -A seen=()
  local pattern transport
  local resolved=()
  for pattern in "${PATTERNS[@]}"; do
    read -r -a PATTERN_XPORTS <<< "$(pattern_transports "${pattern}")"
    for transport in "${PATTERN_XPORTS[@]}"; do
      if ! transport_enabled "${transport}"; then
        continue
      fi
      if [[ -n "${seen[${transport}]:-}" ]]; then
        continue
      fi
      seen["${transport}"]=1
      resolved+=("${transport}")
    done
  done
  join_by "," "${resolved[@]}"
}

EFFECTIVE_PATTERNS_CSV="$(join_by "," "${PATTERNS[@]}")"
EFFECTIVE_TRANSPORTS_CSV="$(resolve_single_effective_transports)"
emit_effective_options_single() {
  local section="$1"
  echo "## Effective Options (${section})"
  echo "- lang: go"
  echo "- suite: single"
  echo "- runs: ${RUNS}"
  echo "- duration_seconds: ${DURATION}"
  echo "- timeout_seconds: ${TIMEOUT_SECONDS}"
  echo "- transport_transition_ms: ${TRANSPORT_TRANSITION_MS}"
  echo "- ws_to_inproc_cooldown_ms: ${SINGLE_WS_TO_INPROC_COOLDOWN_MS}"
  echo "- warmup_ms: ${SINGLE_WARMUP_MS}"
  echo "- batch: ${BATCH:-pattern and size dependent (see Socket Options)}"
  echo "- pin_cpu: ${PIN_CPU}"
  echo "- io_threads: ${IO_THREADS:-${PERF_IO_THREADS:-1}}"
  echo "- allow_manual_socket_overrides: ${PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES:-0}"
  echo "- part_count: ${PART_COUNT}"
  echo "- sndtimeo_ms: ${SNDTIMEO_MS:-${PERF_SINGLE_SNDTIMEO_MS:-200}}"
  echo "- rcvtimeo_ms: ${RCVTIMEO_MS:-${PERF_SINGLE_RCVTIMEO_MS:-200}}"
  echo "- patterns: ${EFFECTIVE_PATTERNS_CSV}"
  echo "- transports: ${EFFECTIVE_TRANSPORTS_CSV}"
  echo "- msg_sizes: ${MSG_SIZES}"
}

append_case_output() {
  local case_log="$1"
  cat "${case_log}" >> "${RAW_RESULTS_FILE}"
  if [[ -s "${case_log}" ]]; then
    printf '\n' >> "${RAW_RESULTS_FILE}"
  fi
}

progress_header_printed=0

progress_pattern_heading() {
  local pattern="$1"
  if [[ "${progress_pattern_heading_last:-}" == "${pattern}" ]]; then
    return
  fi
  progress_pattern_heading_last="${pattern}"
  echo "  > Benchmarking current for ${pattern}..."
}

progress_table_header() {
  if [[ "${progress_header_printed}" -eq 1 ]]; then
    return
  fi
  progress_header_printed=1
  echo "      | Size     |       Throughput |    Bandwidth |  Lat.Mean(ms) |   Lat.P95(ms) |   Lat.P99(ms) |"
  echo "      |----------|------------------|--------------|--------------|--------------|--------------|"
}

progress_case_row() {
  local pattern="$1"
  local size="$2"
  local case_log="$3"
  if [[ "${SMOKE}" -eq 1 ]]; then
    return
  fi
  if grep -Eq '^UNSUPPORTED,' "${case_log}"; then
    python3 "${PERF_REPORT_PY}" status-row --suite single --size "$size" --status unsupported
    return
  fi
  if grep -Eq '^SKIP,' "${case_log}"; then
    python3 "${PERF_REPORT_PY}" status-row --suite single --size "$size" --status skip
    return
  fi
  python3 "${PERF_REPORT_PY}" progress-case-row \
    --suite single \
    --pattern "$pattern" \
    --size "$size" \
    --case-log "$case_log"
}

count_result_lines() {
  local pattern="$1"
  local transport="$2"
  local size="$3"
  local case_log="$4"
  awk -F',' -v pattern="${pattern}" -v transport="${transport}" -v size="${size}" '
    $1 == "RESULT" && $2 == "current" && $3 == pattern && $4 == transport && $5 == size { count++ }
    END { print count + 0 }
  ' "${case_log}"
}

render_tables() {
  python3 "${PERF_REPORT_PY}" render-log-tables --suite single --tmp-dir "$TMP_DIR" \
    --runs "${RUNS}"
}

{
  echo "META,commit,$(git -C "${REPO_DIR}" rev-parse --short HEAD 2>/dev/null || echo unknown)"
  echo "META,core_source,${ZLINK_CORE_SOURCE}"
  echo "META,core_version,${CORE_VERSION}"
  echo "META,core_runtime,${PERF_CORE_RUNTIME_PATH}"
  emit_effective_options_single "start"
} > "${RESULTS_FILE}"
exec 3>&1
exec >/dev/null

result_lines=0
unsupported_cases=0
skip_cases=0
fail=0
expected_cases=0
stop_early=0
FAILURES=()
previous_transport=""

for run in $(seq 1 "${RUNS}"); do
  if [[ "${stop_early}" -eq 1 ]]; then
    break
  fi
  for pattern in "${PATTERNS[@]}"; do
    if [[ "${stop_early}" -eq 1 ]]; then
      break
    fi
    progress_pattern_heading "${pattern}"
    read -r -a PATTERN_XPORTS <<< "$(pattern_transports "${pattern}")"
    for transport in "${PATTERN_XPORTS[@]}"; do
      if [[ "${stop_early}" -eq 1 ]]; then
        break
      fi
      if ! transport_enabled "${transport}"; then
        continue
      fi
      if [[ -n "${previous_transport}" && "${previous_transport}" != "${transport}" ]]; then
        cooldown_ms="${TRANSPORT_TRANSITION_MS}"
        if [[ "${transport}" == "inproc" && ( "${previous_transport}" == "ws" || "${previous_transport}" == "wss" ) ]] &&
           (( cooldown_ms < SINGLE_WS_TO_INPROC_COOLDOWN_MS )); then
          cooldown_ms="${SINGLE_WS_TO_INPROC_COOLDOWN_MS}"
        fi
        sleep_millis "${cooldown_ms}"
      fi
      previous_transport="${transport}"
      echo "    Testing ${transport}:"
      if [[ "${RUNS}" -gt 1 ]]; then
        echo "      run ${run}/${RUNS}:"
      fi
      progress_header_printed=0
      for size in "${SIZES[@]}"; do
        expected_cases=$((expected_cases + 1))
        case_log="${TMP_DIR}/${pattern}_${transport}_${size}_run${run}.log"
        case_rc=0
        run_go_perf \
          --pattern "${pattern}" \
          --transport "${transport}" \
          --msg-size "${size}" \
          --duration "${DURATION}" \
          > "${case_log}" 2>&1 || case_rc=$?
        append_case_output "${case_log}"
        if [[ "${case_rc}" -eq 0 ]]; then
          case_result_lines="$(count_result_lines "${pattern}" "${transport}" "${size}" "${case_log}")"
          if grep -Eq '^UNSUPPORTED,' "${case_log}"; then
            unsupported_cases=$((unsupported_cases + 1))
            expected_cases=$((expected_cases - 1))
            progress_table_header
            progress_case_row "${pattern}" "${size}" "${case_log}"
            continue
          fi
          if grep -Eq '^SKIP,' "${case_log}"; then
            skip_cases=$((skip_cases + 1))
            expected_cases=$((expected_cases - 1))
            progress_table_header
            progress_case_row "${pattern}" "${size}" "${case_log}"
            continue
          fi
          if [[ "${case_result_lines}" -eq 0 ]]; then
            echo "FAIL,current,${pattern},${transport},${size},no_result_lines" >> "${RAW_RESULTS_FILE}"
            fail=$((fail + 1))
            FAILURES+=("${pattern} current ${transport} ${size}B: no_result_lines")
          else
            result_lines=$((result_lines + case_result_lines))
          fi
        else
          if grep -Eq '^UNSUPPORTED,' "${case_log}"; then
            unsupported_cases=$((unsupported_cases + 1))
            expected_cases=$((expected_cases - 1))
            progress_table_header
            progress_case_row "${pattern}" "${size}" "${case_log}"
            continue
          fi
          reason="exit ${case_rc}"
          if [[ "${case_rc}" -eq 124 ]]; then
            reason="timeout"
          fi
          echo "FAIL,current,${pattern},${transport},${size},${reason}" >> "${RAW_RESULTS_FILE}"
          fail=$((fail + 1))
          FAILURES+=("${pattern} current ${transport} ${size}B: ${reason}")
        fi
        progress_table_header
        progress_case_row "${pattern}" "${size}" "${case_log}"
        if [[ "${PERF_FAIL_FAST:-0}" == "1" && "${fail}" -gt 0 ]]; then
          stop_early=1
          break
        fi
      done
      echo "    Testing ${transport}: Done"
    done
  done
done

table_output="$(render_tables)"
if [[ -n "${table_output}" ]]; then
  printf '%s\n' "${table_output}" >> "${RESULTS_FILE}"
fi

if [[ "${#FAILURES[@]}" -gt 0 ]]; then
  {
    echo
    echo "## Failures"
    for failure in "${FAILURES[@]}"; do
      echo "- ${failure}"
    done
  } >> "${RESULTS_FILE}"
fi

{
  echo
  echo "## Socket Options"
  echo "| Pattern | Transport | Size | Socket | SNDHWM | RCVHWM | Batch |"
  echo "|---------|-----------|------|--------|--------|--------|-------|"
  awk -F, '$1 == "SOCKET_OPTIONS" && !seen[$0]++ {
    printf "| %s | %s | %s | %s | %s | %s | %s |\n", $2, $3, $4, $5, $6, $7, $8
  }' "${RAW_RESULTS_FILE}"
} >> "${RESULTS_FILE}"

expected_result_lines=$((expected_cases * 5))
status="partial"
if [[ "${result_lines}" -eq "${expected_result_lines}" ]]; then
  status="complete"
fi

{
  expected_result_lines=$((expected_cases * 5))
  echo
  emit_effective_options_single "result"
  if [[ "${result_lines}" -gt 0 && -s "${RAW_RESULTS_FILE}" ]]; then
    echo
    echo "## Result Data"
    python3 "${PERF_REPORT_PY}" median-result-data "${RAW_RESULTS_FILE}" \
      --suite single --runs "${RUNS}"
  fi
  echo
  echo "## Completion"
  echo "- success: $((result_lines / 5))"
  echo "- unsupported: ${unsupported_cases}"
  echo "- skip: ${skip_cases}"
  echo "- fail: ${fail}"
  echo "- status: ${status}"
  echo "- expected_result_lines: ${expected_result_lines}"
  echo "- actual_result_lines: ${result_lines}"
  echo
  echo "Saved result file: ${RESULTS_FILE} (status=${status})"
} >> "${RESULTS_FILE}"

if [[ -n "${OUTPUT_FILE}" ]]; then
  cp "${RESULTS_FILE}" "${OUTPUT_FILE}"
fi

exec >&3
cat "${RESULTS_FILE}"

if [[ "${status}" != "complete" ]]; then
  exit 1
fi
