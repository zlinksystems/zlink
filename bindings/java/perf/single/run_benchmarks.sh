#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
JAVA_BINDINGS_DIR="$(cd "${ROOT_DIR}/.." && pwd)"
REPO_DIR="$(cd "${ROOT_DIR}/../../.." && pwd)"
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
export ZLINK_CORE_INCLUDE_DIR ZLINK_CORE_LIB_DIR
source "${ROOT_DIR}/require_java25.sh"
CORE_RUNTIME="${ZLINK_LOCAL_CORE_RUNTIME}"
RESULTS_ROOT="${PERF_RESULTS_DIR:-${ROOT_DIR}/results}"
PATTERN="ALL"
TRANSPORTS="${PERF_TRANSPORTS:-}"
MSG_SIZES="${PERF_MSG_SIZES:-64,256,1024,4096,16384,65536}"
RUNS=1
DURATION="${PERF_SINGLE_DURATION_SECONDS:-5}"
BATCH_OPTION=""
PART_COUNT="${PERF_PART_COUNT:-2}"
RESULTS_TAG="${PERF_RESULTS_TAG:-}"
BUILD_DIR=""
OUTPUT_PATH=""
PIN_CPU="${PERF_TASKSET:-0}"
REUSE_BUILD=0
CLEAN_BUILD=0
IO_THREADS="${PERF_IO_THREADS:-}"
socket_args=()
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2.
# tests/runner_report.sh checks this against PerfArgs.SINGLE_DEFAULT_SOCKET_TIMEOUT_MS.
readonly SINGLE_SOCKET_TIMEOUT_MS=200
SNDTIMEO_MS="${PERF_SINGLE_SNDTIMEO_MS:-${SINGLE_SOCKET_TIMEOUT_MS}}"
RCVTIMEO_OPTION=""
# Keep in sync with PerfSingleBatch.SINGLE_WARMUP_MS (§1.1.3).
readonly SINGLE_WARMUP_MS=1000
TRANSPORT_TRANSITION_MS="${PERF_TRANSPORT_TRANSITION_MS:-3000}"
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1, PERF_TRANSPORT_TRANSITION_MS.
readonly SINGLE_WS_TO_INPROC_COOLDOWN_MS=30000

usage() {
  cat <<'USAGE'
Usage: perf/single/run_benchmarks.sh [options]

Options:
  -h, --help            Show this help.
  --pattern NAME         Pattern list or ALL.
  --transports LIST      Transport list override.
  --msg-sizes LIST       Payload sizes.
  --runs N               Iterations per pattern/transport/size.
  --duration N           Active duration in seconds (default: 5).
  --batch N              Diagnostic batch size override (takes priority over PERF_SINGLE_BATCH).
  --part-count N         Application frame count per measured message (1 or 2; default: 2).
  --build-dir PATH       Build directory override.
  --reuse-build          Reuse existing installDist output.
  --clean-build          Delete build dir before installDist.
  --output PATH          Tee report output to PATH.
  --pin-cpu              Pin to the first allowed CPU on Linux.
  --io-threads N         Context I/O threads (default: 1).
  --hwm N                Debug-only send/receive HWM fallback (default: 0).
  --send-hwm N           Debug-only send HWM override.
  --recv-hwm N           Debug-only receive HWM override.
  --buf SIZE             Debug-only send/receive buffer override.
  --sndbuf SIZE          Debug-only send buffer override.
  --rcvbuf SIZE          Debug-only receive buffer override.
  --sndtimeo N           Send timeout ms.
  --rcvtimeo N           Receive timeout for batch finish after the active deadline (ms).
  --send-timeout-ms N    Alias of --sndtimeo.
  --recv-timeout-ms N    Alias of --rcvtimeo.
  --results-dir PATH     Results root override.
  --results-tag NAME     Optional report suffix tag.
  --core-version VERSION Download and use the specified released Core version.

Notes:
  - Each process uses one application thread.
  - See doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 for warmup and batch defaults,
    including supported REQREP sizes, and §7.1 for transport cooldowns.
  - Manual HWM and buffer overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1.
  - The runner uses the current workspace Core (core/build) by default.
    Pass --core-version to use a released Core runtime.
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pattern) PATTERN="${2:-}"; shift ;;
    --transports) TRANSPORTS="${2:-}"; shift ;;
    --msg-sizes) MSG_SIZES="${2:-}"; shift ;;
    --runs) RUNS="${2:-}"; shift ;;
    --duration) DURATION="${2:-}"; shift ;;
    --batch) BATCH_OPTION="${2:?--batch requires a value}"; shift ;;
    --part-count) PART_COUNT="${2:-}"; shift ;;
    --build-dir) BUILD_DIR="${2:-}"; shift ;;
    --reuse-build) REUSE_BUILD=1 ;;
    --clean-build) CLEAN_BUILD=1 ;;
    --output) OUTPUT_PATH="${2:-}"; shift ;;
    --pin-cpu) PIN_CPU=1 ;;
    --io-threads) IO_THREADS="${2:-}"; shift ;;
    --hwm|--send-hwm|--recv-hwm|--buf|--sndbuf|--rcvbuf)
      socket_args+=("$1" "${2:?$1 requires a value}")
      shift
      ;;
    --sndtimeo|--send-timeout-ms) SNDTIMEO_MS="${2:?$1 requires a value}"; shift ;;
    --rcvtimeo|--recv-timeout-ms) RCVTIMEO_OPTION="${2:?$1 requires a value}"; shift ;;
    --results-dir) RESULTS_ROOT="${2:-}"; shift ;;
    --results-tag) RESULTS_TAG="${2:-}"; shift ;;
    --core-version) shift ;;
    --core-version=*) ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 1 ;;
  esac
  shift
done

if [[ "${PART_COUNT}" != "1" && "${PART_COUNT}" != "2" ]]; then
  echo "--part-count must be 1 or 2." >&2
  exit 1
fi
export PERF_PART_COUNT="${PART_COUNT}"

failure_reason_from_output() {
  local output_text="$1"
  python3 - "$output_text" <<'PY'
import sys

for raw in sys.argv[1].splitlines():
    if not raw.startswith("FAIL,"):
        continue
    parts = raw.strip().split(",", 5)
    if len(parts) == 6 and parts[5]:
        print(parts[5])
        raise SystemExit(0)
print("process_exit_nonzero")
PY
}

trim_csv() {
  printf '%s' "$1" | awk -F',' '{for (i=1; i<=NF; ++i) {gsub(/^[[:space:]]+|[[:space:]]+$/, "", $i); printf "%s%s", (i>1?",":""), $i}}'
}

for numeric_opt in RUNS DURATION; do
  value="${!numeric_opt}"
  if [[ ! "${value}" =~ ^[0-9]+$ || ! "${value}" =~ [1-9] ]]; then
    echo "${numeric_opt,,} must be >= 1" >&2
    exit 1
  fi
  printf -v "${numeric_opt}" '%d' "$((10#${value}))"
done

# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1.
TIMEOUT_SECONDS="$((DURATION * 6 + 15))"
if (( TIMEOUT_SECONDS < 30 )); then
  TIMEOUT_SECONDS=30
fi
TIMEOUT_SECONDS="${PERF_SINGLE_TIMEOUT_SECONDS:-${TIMEOUT_SECONDS}}"
if [[ ! "${TIMEOUT_SECONDS}" =~ ^[0-9]+$ || ! "${TIMEOUT_SECONDS}" =~ [1-9] ]]; then
  echo "PERF_SINGLE_TIMEOUT_SECONDS must be >= 1" >&2
  exit 1
fi

RCVTIMEO_MS="${RCVTIMEO_OPTION:-${PERF_SINGLE_RCVTIMEO_MS:-${SINGLE_SOCKET_TIMEOUT_MS}}}"
PUBSUB_RCVTIMEO_MS="${RCVTIMEO_OPTION:-${PERF_SINGLE_PUBSUB_RCVTIMEO_MS:-${RCVTIMEO_MS}}}"

if [[ "${PATTERN}" == "ALL" ]]; then
  PATTERN="PAIR,PUBSUB,DEALER_DEALER,DEALER_ROUTER,DEALER_ROUTER_REQREP,ROUTER_ROUTER,ROUTER_ROUTER_REQREP"
fi
PATTERN="$(trim_csv "${PATTERN}" | tr '[:lower:]' '[:upper:]')"
for numeric_opt in SNDTIMEO_MS RCVTIMEO_MS PUBSUB_RCVTIMEO_MS; do
  value="${!numeric_opt}"
  if [[ ! "${value}" =~ ^[0-9]+$ || ! "${value}" =~ [1-9] ]]; then
    echo "${numeric_opt,,} must be >= 1" >&2
    exit 1
  fi
done
if [[ ! "${TRANSPORT_TRANSITION_MS}" =~ ^[0-9]+$ ]]; then
  echo "transport_transition_ms must be >= 0" >&2
  exit 1
fi

detect_platform() {
  case "$(uname -s)" in
    Linux*) echo "linux" ;;
    Darwin*) echo "macos" ;;
    MINGW*|MSYS*|CYGWIN*) echo "windows" ;;
    *) echo "$(uname -s | tr '[:upper:]' '[:lower:]')" ;;
  esac
}

default_transports() {
  if [[ "$(uname -s)" == "Linux" ]]; then
    echo "tcp,tls,ws,wss,inproc,ipc"
  else
    echo "tcp,tls,ws,wss,inproc"
  fi
}

filter_transports() {
  python3 - "$1" <<'PY'
import sys

items = [item.strip() for item in sys.argv[1].split(",") if item.strip()]
allowed = {"tcp", "tls", "ws", "wss", "inproc", "ipc"}
print(",".join(item for item in items if item in allowed))
PY
}

prune_reports() {
  local report_dir="$1"
  local count
  count="$(find "${report_dir}" -maxdepth 1 -type f -name "${REPORT_PREFIX}*.txt" | wc -l | tr -d ' ')"
  if [[ -z "${count}" || "${count}" -le 100 ]]; then
    return
  fi
  find "${report_dir}" -maxdepth 1 -type f -name "${REPORT_PREFIX}*.txt" -printf '%f\n' \
    | sort \
    | sed -n "1,$((count - 100))p" \
    | while read -r old_file; do
        rm -f "${report_dir}/${old_file}"
      done
}

sleep_ms() {
  python3 - "$1" <<'PY'
import sys
import time
time.sleep(int(sys.argv[1]) / 1000.0)
PY
}

resolve_build_dir() {
  if [[ -n "${BUILD_DIR}" ]]; then
    printf '%s' "${BUILD_DIR%/}/perf-single"
  else
    printf '%s' "${ROOT_DIR}/single/Zlink.BindingBench/build"
  fi
}

ensure_single_runner() {
  local build_dir="$1"
  local runner_path="$2"
  local install_dir="${build_dir}/install"
  local dist_zip="${build_dir}/distributions/zlink-java-perf-single.zip"
  if [[ -x "${runner_path}" && -s "${runner_path}" ]]; then
    return 0
  fi
  rm -f "${runner_path}"
  if [[ -f "${dist_zip}" ]]; then
    mkdir -p "${install_dir}"
    unzip -qo "${dist_zip}" -d "${install_dir}"
  fi
}

read_core_metadata() {
  local prefix="" build_dir="" manifest=""
  if [[ "${ZLINK_CORE_RELEASE_MODE}" -eq 1 ]]; then
    prefix="${ZLINK_CORE_PACKAGE_PREFIX}"
    manifest="${core_manifest}"
  else
    build_dir="${REPO_DIR}/core/build"
    if [[ "${ZLINK_IS_WINDOWS_NATIVE}" -eq 1 ]]; then
      build_dir="${build_dir}/windows-x64"
      prefix="${build_dir}/install"
    fi
  fi
  python3 - "${CORE_RUNTIME}" "${prefix}" "${build_dir}" "${manifest}" <<'PY'
import json
import re
import sys
from pathlib import Path

runtime = Path(sys.argv[1]).resolve()
prefix, build_dir, manifest = sys.argv[2:]

def build_type():
    if prefix:
        # An installed CMake export records the configuration of its runtime.
        package = Path(prefix)
        configurations = set()
        for export_dir in (package / "lib/cmake/zlink", package / "CMake"):
            for target in export_dir.glob("zlinkTargets-*.cmake"):
                content = target.read_text(encoding="utf-8")
                config = re.search(r'^# Generated CMake target import file for configuration "([^"]+)"', content, re.M)
                if not config:
                    continue
                locations = re.findall(r'^\s+IMPORTED_LOCATION_\w+ "\$\{_IMPORT_PREFIX\}/([^"]+)"', content, re.M)
                if any((package / location).resolve() == runtime for location in locations):
                    configurations.add(config.group(1))
        if configurations:
            return configurations.pop() if len(configurations) == 1 else "unknown"
    if build_dir and Path(build_dir).resolve() in runtime.parents:
        cache = Path(build_dir) / "CMakeCache.txt"
        if cache.is_file():
            values = dict(re.findall(r'^(CMAKE_BUILD_TYPE|CMAKE_CONFIGURATION_TYPES):[^=]+=(.*)$',
                                     cache.read_text(encoding="utf-8"), re.M))
            if not values.get("CMAKE_CONFIGURATION_TYPES"):
                return values.get("CMAKE_BUILD_TYPE", "").strip() or "unknown"
    return "unknown"

def release_revision():
    if manifest:
        try:
            with open(manifest, encoding="utf-8") as metadata:
                revision = json.load(metadata).get("source", {}).get("revision")
            if isinstance(revision, str) and revision.strip():
                return revision.strip()
        except (AttributeError, OSError, ValueError):
            pass
    return "unknown"

try:
    configuration = build_type()
except (OSError, ValueError):
    configuration = "unknown"
print(configuration, release_revision(), sep="\t")
PY
}

require_java25

core_metadata="$(read_core_metadata)"
IFS=$'\t' read -r core_build_type core_revision <<< "${core_metadata}"
if [[ "${ZLINK_CORE_RELEASE_MODE}" -eq 0 ]]; then
  if core_revision="$(git -C "${REPO_DIR}" rev-parse HEAD 2>/dev/null)"; then
    if [[ -n "$(git -C "${REPO_DIR}" status --porcelain --untracked-files=normal)" ]]; then
      core_revision+="-dirty"
    fi
  else
    core_revision=unknown
  fi
fi

mkdir -p "${RESULTS_ROOT}/single/report"
cd "${ROOT_DIR}"
PROJECT_BUILD_DIR="$(resolve_build_dir)"
RUNNER="${PROJECT_BUILD_DIR}/install/zlink-java-perf-single/bin/zlink-java-perf-single"
if [[ "${CLEAN_BUILD}" -eq 1 ]]; then
  rm -rf "${PROJECT_BUILD_DIR}"
fi
ensure_single_runner "${PROJECT_BUILD_DIR}" "${RUNNER}"
if [[ "${REUSE_BUILD}" -eq 0 ]]; then
  "${JAVA_BINDINGS_DIR}/gradlew" --no-daemon -p "${JAVA_BINDINGS_DIR}" \
    -PzlinkPerfBuildDir="${PROJECT_BUILD_DIR}" :perf-single:installDist >/dev/null
fi
ensure_single_runner "${PROJECT_BUILD_DIR}" "${RUNNER}"
if [[ ! -f "${CORE_RUNTIME}" ]]; then
  echo "core runtime not found: ${CORE_RUNTIME}" >&2
  echo "Build core/build before running Java perf." >&2
  exit 1
fi
if [[ "${ZLINK_CORE_RELEASE_MODE}" -eq 0 ]] && find "${REPO_DIR}/core/include" "${REPO_DIR}/core/src" \
    -type f \( -name '*.h' -o -name '*.hpp' -o -name '*.c' -o -name '*.cc' -o -name '*.cpp' \) \
    -newer "${CORE_RUNTIME}" -print -quit | grep -q .; then
  echo "core runtime is older than core source: ${CORE_RUNTIME}" >&2
  echo "Run: cmake --build core/build" >&2
  exit 1
fi
export ZLINK_LIBRARY_PATH="${CORE_RUNTIME}"
echo "Perf runtime libzlink: ${CORE_RUNTIME}"
if [[ ! -x "${RUNNER}" || ! -s "${RUNNER}" ]]; then
  if [[ "${REUSE_BUILD}" -eq 1 ]]; then
    echo "runner not found for --reuse-build: ${RUNNER}" >&2
  else
    echo "runner not found: ${RUNNER}" >&2
  fi
  exit 1
fi

platform="$(detect_platform)"
timestamp="$(date +%Y%m%d_%H%M%S)"
REPORT_PREFIX="perf_java_"
report="${RESULTS_ROOT}/single/report/${REPORT_PREFIX}single_${platform}_${timestamp}"
if [[ -n "${RESULTS_TAG}" ]]; then
  report="${report}_${RESULTS_TAG}"
fi
report="${report}.txt"

tmp_metrics="$(mktemp)"
tmp_cases="$(mktemp)"
tmp_socket_options="$(mktemp)"
tmp_stderr="$(mktemp)"
trap 'rm -f "${tmp_metrics}" "${tmp_cases}" "${tmp_socket_options}" "${tmp_stderr}"' EXIT

metrics_regex='^(throughput|bandwidth|latency|latency_p95|latency_p99)$'
runner_cmd=("${RUNNER}")
if [[ "${PIN_CPU}" == "1" ]]; then
  if [[ "$(uname -s)" != "Linux" ]]; then
    echo "--pin-cpu is only supported on Linux in this runner" >&2
    exit 1
  fi
  if ! command -v taskset >/dev/null 2>&1; then
    echo "--pin-cpu requires taskset" >&2
    exit 1
  fi
  affinity="$(taskset -pc "$$")"
  allowed_cpus="${affinity##* }"
  runner_cmd=("taskset" "-c" "${allowed_cpus%%[,-]*}" "${RUNNER}")
fi
if command -v timeout >/dev/null 2>&1; then
  runner_cmd=("timeout" "${TIMEOUT_SECONDS}s" "${runner_cmd[@]}")
fi

MSG_SIZES="$(trim_csv "${MSG_SIZES}")"
TRANSPORTS="$(filter_transports "${TRANSPORTS:-$(default_transports)}")"
IFS=',' read -r -a patterns <<< "${PATTERN}"
IFS=',' read -r -a msg_sizes <<< "${MSG_SIZES}"
IFS=',' read -r -a transports <<< "${TRANSPORTS}"

fail_fast="${PERF_FAIL_FAST:-0}"
stopped=0
for pattern in "${patterns[@]}"; do
  for transport_index in "${!transports[@]}"; do
    transport="${transports[$transport_index]}"
    if (( ! stopped )); then
      echo "    Testing ${transport}:"
    fi
    for size in "${msg_sizes[@]}"; do
      if [[ "${platform}" == windows && "${transport}" == ipc ]]; then
        printf '%s,%s,%s,skip,windows_ipc\n' "${pattern}" "${transport}" "${size}" >> "${tmp_cases}"
        printf '      SKIP %s %s %sB (Windows IPC)\n' "${pattern}" "${transport}" "${size}"
        continue
      fi
      if (( stopped )); then
        printf '%s,%s,%s,fail,fail_fast\n' "${pattern}" "${transport}" "${size}" >> "${tmp_cases}"
        continue
      fi

      case_status=success
      case_reason=""
      case_metrics=""
      for ((run=1; run<=RUNS; run++)); do
        cmd=("${runner_cmd[@]}" "${pattern}" "${transport}" "${size}" \
          --duration "${DURATION}" --sndtimeo "${SNDTIMEO_MS}" \
          "${socket_args[@]}")
        if [[ -n "${RCVTIMEO_OPTION}" ]]; then
          cmd+=(--rcvtimeo "${RCVTIMEO_OPTION}")
        fi
        if [[ -n "${BATCH_OPTION}" ]]; then
          cmd+=(--batch "${BATCH_OPTION}")
        fi
        if [[ -n "${IO_THREADS}" ]]; then
          cmd+=(--io-threads "${IO_THREADS}")
        fi
        status=0
        output="$("${cmd[@]}" </dev/null 2>"${tmp_stderr}")" || status=$?
        awk -v prefix="${pattern},${transport},${size},${run}" \
          '/^SOCKET_OPTIONS(,|$)/ { print prefix "," $0 }' "${tmp_stderr}" >> "${tmp_socket_options}"
        grep -vE '^SOCKET_OPTIONS(,|$)' "${tmp_stderr}" >&2 || true
        if (( RUNS > 1 )); then
          printf '      run %s/%s:\n' "${run}" "${RUNS}"
        fi
        if [[ "${status}" -eq 124 ]]; then
          case_reason="timeout_after_${TIMEOUT_SECONDS}s"
        elif [[ "${output}" == UNSUPPORTED,* ]]; then
          case_status=unsupported
          continue
        elif [[ "${output}" == SKIP,* ]]; then
          case_status=skip
          case_reason=skip
          continue
        elif [[ "${status}" -ne 0 ]]; then
          case_reason="$(failure_reason_from_output "${output}")"
        else
          if metrics="$(awk -F',' -v pattern="${pattern}" -v transport="${transport}" \
            -v size="${size}" -v run="${run}" -v names="${metrics_regex}" '
            NF == 7 && $1 == "RESULT" && $2 == "current" && $3 == toupper(pattern) &&
              $4 == tolower(transport) && $5 == size && $6 ~ names &&
              $7 ~ /^-?[0-9]+(\.[0-9]+)?[[:space:]]*$/ {
                if (seen[$6]++) duplicate = 1
                metrics[++count] = pattern "," transport "," size "," run "," $6 "," $7
              }
            END {
              if (duplicate || count != 5) exit 1
              for (i = 1; i <= count; i++) print metrics[i]
            }' <<< "${output}")"; then
            case_metrics+="${metrics}"$'\n'
            continue
          fi
          case_reason="missing_required_result_lines"
        fi
        case_status=fail
        printf 'Failed %s %s %sB (run %s, exit %s) %s\n' \
          "${pattern}" "${transport}" "${size}" "${run}" "${status}" "${case_reason}" >&2
        if [[ "${fail_fast}" == "1" ]]; then
          stopped=1
        fi
        break
      done
      if [[ "${case_status}" == success ]]; then
        printf '%s' "${case_metrics}" >> "${tmp_metrics}"
      fi
      printf '%s,%s,%s,%s,"%s"\n' "${pattern}" "${transport}" "${size}" "${case_status}" \
        "${case_reason//\"/\"\"}" >> "${tmp_cases}"
    done
    if (( stopped )); then
      continue
    fi
    echo "    Testing ${transport}: Done"
    if (( transport_index + 1 < ${#transports[@]} )); then
      cooldown_ms=$((10#${TRANSPORT_TRANSITION_MS}))
      next_transport="${transports[$((transport_index + 1))]}"
      if [[ "${next_transport}" == "inproc" && ( "${transport}" == "ws" || "${transport}" == "wss" ) ]] \
        && (( cooldown_ms < SINGLE_WS_TO_INPROC_COOLDOWN_MS )); then
        cooldown_ms="${SINGLE_WS_TO_INPROC_COOLDOWN_MS}"
      fi
      if (( cooldown_ms > 0 )); then
        printf '    [transport cooldown %sms]\n' "${cooldown_ms}"
        sleep_ms "${cooldown_ms}"
      fi
    fi
  done
done

report_args=(
  --metrics "${tmp_metrics}" --cases "${tmp_cases}" --socket-options "${tmp_socket_options}"
  --report "${report}" --lang java --patterns "${PATTERN}" --transports "${TRANSPORTS}"
  --msg-sizes "${MSG_SIZES}" --runs "${RUNS}" --duration "${DURATION}"
  --sndtimeo-ms "${SNDTIMEO_MS}" --rcvtimeo-ms "${RCVTIMEO_MS}" --pubsub-rcvtimeo-ms "${PUBSUB_RCVTIMEO_MS}"
  --warmup-ms "${SINGLE_WARMUP_MS}" --timeout-seconds "${TIMEOUT_SECONDS}"
  --build-type "${core_build_type}" --core-revision "${core_revision}"
  --output "${OUTPUT_PATH}" --results-tag "${RESULTS_TAG}" --fail-fast "${fail_fast}"
  --pin-cpu "${PIN_CPU}" --io-threads "${IO_THREADS}" --batch "${BATCH_OPTION:-${PERF_SINGLE_BATCH:-}}"
  "--hwm=${PERF_SINGLE_HWM:-}" "--send-hwm=${PERF_SINGLE_SNDHWM:-}" "--recv-hwm=${PERF_SINGLE_RCVHWM:-}"
  "--sndbuf=${PERF_SINGLE_SNDBUF:-}" "--rcvbuf=${PERF_SINGLE_RCVBUF:-}"
)
for ((i=0; i<${#socket_args[@]}; i+=2)); do
  report_args+=("${socket_args[i]}=${socket_args[i+1]}")
done
if [[ "${PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES:-0}" == "1" ]]; then
  report_args+=(--allow-manual-socket-overrides)
fi

report_status=0
PERF_CORE_SOURCE="${ZLINK_CORE_SOURCE}" PERF_CORE_VERSION="${ZLINK_CORE_VERSION}" \
  PERF_CORE_RUNTIME="${CORE_RUNTIME}" \
  python3 "${REPO_DIR}/bindings/python/perf/perf_report.py" render-single "${report_args[@]}" || report_status=$?
if (( report_status <= 1 )); then
  prune_reports "${RESULTS_ROOT}/single/report"
fi
exit "${report_status}"
