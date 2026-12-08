#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOTNET_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
REPO_DIR="$(cd "${DOTNET_DIR}/../.." && pwd)"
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
PROJECT="${DOTNET_DIR}/perf/single/Zlink.BindingBench/Zlink.BindingBench.csproj"
PROJECT_DIR="${DOTNET_DIR}/perf/single/Zlink.BindingBench"
RESULTS_ROOT="${DOTNET_DIR}/perf/results"
PATTERN="ALL"
TRANSPORTS="${PERF_TRANSPORTS:-}"
MSG_SIZES="${PERF_MSG_SIZES:-64,256,1024,4096,16384,65536}"
DURATION="${PERF_SINGLE_DURATION_SECONDS:-5}"
PART_COUNT="${PERF_PART_COUNT:-2}"
BATCH="${PERF_SINGLE_BATCH:-}"
RUNS="${PERF_RUNS:-1}"
RESULTS_TAG=""
CONFIGURATION="${PERF_CONFIGURATION:-Release}"
REUSE_BUILD=0
CLEAN_BUILD=0
BUILD_DIR=""
PIN_CPU=0
IO_THREADS=""
OUTPUT_FILE=""
SINGLE_HWM="${PERF_SINGLE_HWM:-}"
SINGLE_SNDHWM="${PERF_SINGLE_SNDHWM:-}"
SINGLE_RCVHWM="${PERF_SINGLE_RCVHWM:-}"
SINGLE_BUF=""
SINGLE_SNDBUF=""
SINGLE_RCVBUF=""
ALLOW_MANUAL_SOCKET_OVERRIDES="${PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES:-0}"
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

usage() {
  cat <<'USAGE'
Usage: perf/single/run_benchmarks.sh [options]

Measure current zlink .NET binding single-pattern performance.

Options:
  -h, --help            Show this help.
  --pattern NAME        Pattern list (comma-separated) or ALL.
  --duration N          Active duration seconds (default: 5).
  --part-count N        Measured application parts (default: 2; 1 for diagnostics).
  --batch N             Diagnostic batch size override, ahead of PERF_SINGLE_BATCH.
                        Batch defaults and supported REQREP sizes:
                        doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.
  --msg-sizes LIST      Message size list (default: 64,256,1024,4096,16384,65536).
  --transports LIST     Transport list override.
  --runs N              Iterations per configuration (default: 1).
  --build-dir PATH      Build and load the benchmark from PATH.
  --reuse-build         Reuse existing build output.
  --clean-build         Remove project bin/obj before build.
  --output PATH         Write a copy of the benchmark report.
  --pin-cpu             Pin benchmark process to the first available CPU on Linux.
  --io-threads N        Diagnostic override for context I/O threads (default: 1).
  --hwm N               Debug-only common socket HWM override (default: 0).
                        Requires PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1.
  --send-hwm N          Debug-only PERF_SINGLE_SNDHWM override.
  --recv-hwm N          Debug-only PERF_SINGLE_RCVHWM override.
  --buf SIZE            Debug-only override for both PERF_SINGLE_SNDBUF and PERF_SINGLE_RCVBUF.
  --sndbuf SIZE         Debug-only PERF_SINGLE_SNDBUF override (e.g. 64b, 1k, 64k).
  --rcvbuf SIZE         Debug-only PERF_SINGLE_RCVBUF override (e.g. 64b, 1k, 64k).
  --results-dir PATH    Override result root directory.
  --results-tag NAME    Optional report suffix tag.
  --core-version VERSION Download and use the specified released Core version.

Notes:
  - result is saved under results/single/report/ as
    perf_dotnet_single_<platform>_YYYYMMDD_HHMMSS[_<tag>].txt.
  - see doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1 for transport cooldown and case timeouts.
  - each run's actual batch size is listed under Socket Options in the report.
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

  local build_args=(-c "${CONFIGURATION}" -m:1)
  if [[ -n "${BUILD_DIR}" ]]; then
    build_args+=(--output "${BUILD_DIR}")
  fi
  dotnet build "${PROJECT}" "${build_args[@]}" >/dev/null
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
  zlink_sync_linux_native_dirs_by_find "${BUILD_DIR:-${PROJECT_DIR}/bin}" '*linux-x64/native'
}

validate_uint() {
  local label="$1"
  local value="$2"
  if [[ ! "${value}" =~ ^0*[1-9][0-9]*$ ]]; then
    echo "${label} must be a positive integer." >&2
    exit 1
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --pattern)
      PATTERN="${2:-}"
      shift
      ;;
    --transports)
      TRANSPORTS="${2:-}"
      shift
      ;;
    --msg-sizes)
      MSG_SIZES="${2:-}"
      shift
      ;;
    --duration)
      DURATION="${2:-}"
      shift
      ;;
    --part-count)
      PART_COUNT="${2:-}"
      shift
      ;;
    --batch)
      BATCH="${2:?--batch requires a positive integer}"
      shift
      ;;
    --runs)
      RUNS="${2:-}"
      shift
      ;;
    --build-dir)
      BUILD_DIR="${2:-}"
      shift
      ;;
    --reuse-build)
      REUSE_BUILD=1
      ;;
    --clean-build)
      CLEAN_BUILD=1
      ;;
    --output)
      OUTPUT_FILE="${2:-}"
      shift
      ;;
    --pin-cpu)
      PIN_CPU=1
      ;;
    --io-threads)
      IO_THREADS="${2:-}"
      shift
      ;;
    --hwm)
      SINGLE_HWM="${2:-}"
      shift
      ;;
    --send-hwm)
      SINGLE_SNDHWM="${2:-}"
      shift
      ;;
    --recv-hwm)
      SINGLE_RCVHWM="${2:-}"
      shift
      ;;
    --buf)
      SINGLE_BUF="${2:-}"
      shift
      ;;
    --sndbuf)
      SINGLE_SNDBUF="${2:-}"
      shift
      ;;
    --rcvbuf)
      SINGLE_RCVBUF="${2:-}"
      shift
      ;;
    --results-dir)
      RESULTS_ROOT="${2:-}"
      shift
      ;;
    --results-tag)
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

if [[ "${REUSE_BUILD}" -eq 1 && "${CLEAN_BUILD}" -eq 1 ]]; then
  echo "--reuse-build and --clean-build are mutually exclusive." >&2
  exit 1
fi

validate_uint "--duration" "${DURATION}"
validate_uint "--runs" "${RUNS}"
if [[ "${PART_COUNT}" != "1" && "${PART_COUNT}" != "2" ]]; then
  echo "--part-count must be 1 or 2." >&2
  exit 1
fi
export PERF_PART_COUNT="${PART_COUNT}"
if [[ -n "${IO_THREADS}" ]]; then
  validate_uint "--io-threads" "${IO_THREADS}"
fi
if [[ -n "${BATCH}" ]]; then
  validate_uint "--batch" "${BATCH}"
fi

SINGLE_SNDBUF="${SINGLE_SNDBUF:-${SINGLE_BUF:-${PERF_SINGLE_SNDBUF:-}}}"
SINGLE_RCVBUF="${SINGLE_RCVBUF:-${SINGLE_BUF:-${PERF_SINGLE_RCVBUF:-}}}"
if [[ -n "${SINGLE_HWM}${SINGLE_SNDHWM}${SINGLE_RCVHWM}${SINGLE_SNDBUF}${SINGLE_RCVBUF}" &&
      "${ALLOW_MANUAL_SOCKET_OVERRIDES}" != "1" ]]; then
  echo "Error: single manual socket overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1." >&2
  exit 1
fi

if [[ ! "${MSG_SIZES}" =~ ^0*[1-9][0-9]*(,0*[1-9][0-9]*)*$ ]]; then
  echo "--msg-sizes must be a comma-separated list of positive integers." >&2
  exit 1
fi

if [[ -n "${TRANSPORTS}" && ! "${TRANSPORTS}" =~ ^[a-z]+(,[a-z]+)*$ ]]; then
  echo "--transports must be a comma-separated list of transport names." >&2
  exit 1
fi

source "${REPO_DIR}/bindings/tools/local_core_runtime.sh"
CORE_LIB="${ZLINK_LOCAL_CORE_RUNTIME}"
ensure_build_output
prepare_core_runtime

CORE_REVISION="${PERF_CORE_REVISION:-}"
if [[ -z "${CORE_REVISION}" ]]; then
  if [[ "${ZLINK_CORE_RELEASE_MODE}" -eq 1 ]]; then
    CORE_REVISION="$(sed -n 's/^[[:space:]]*"revision":[[:space:]]*"\([^"]*\)".*/\1/p' "${core_manifest}")"
  elif [[ ! -L "${REPO_DIR}/core/build" ]] &&
       git -C "${REPO_DIR}" diff --quiet HEAD -- core; then
    CORE_REVISION="$(git -C "${REPO_DIR}" rev-parse HEAD)"
  fi
fi

EMITTER="${SCRIPT_DIR}/run_emit.py"
EMIT_ARGS=("${PATTERN}" "--runs" "${RUNS}" "--results-dir" "${RESULTS_ROOT}")
if [[ -n "${BUILD_DIR}" ]]; then
  EMIT_ARGS+=("--build-dir" "${BUILD_DIR}")
fi
if [[ -n "${RESULTS_TAG}" ]]; then
  EMIT_ARGS+=("--results-tag" "${RESULTS_TAG}")
fi
if [[ -n "${OUTPUT_FILE}" ]]; then
  EMIT_ARGS+=("--output" "${OUTPUT_FILE}")
fi
if [[ "${PIN_CPU}" -eq 1 ]]; then
  EMIT_ARGS+=("--pin-cpu")
fi

EMIT_ENV=(
  "PERF_SINGLE_DURATION_SECONDS=${DURATION}"
  "PERF_SINGLE_BATCH=${BATCH}"
  "PERF_CONFIGURATION=${CONFIGURATION}"
  "PERF_CORE_SOURCE=${ZLINK_CORE_SOURCE}"
  "PERF_CORE_VERSION=${ZLINK_CORE_VERSION}"
  "PERF_CORE_RUNTIME=${CORE_LIB}"
  "PERF_CORE_REVISION=${CORE_REVISION}"
)
if [[ -n "${TRANSPORTS}" ]]; then
  EMIT_ENV+=("PERF_TRANSPORTS=${TRANSPORTS}")
fi
if [[ -n "${MSG_SIZES}" ]]; then
  EMIT_ENV+=("PERF_MSG_SIZES=${MSG_SIZES}")
fi
if [[ -n "${IO_THREADS}" ]]; then
  EMIT_ENV+=("PERF_IO_THREADS=${IO_THREADS}")
fi
if [[ -n "${SINGLE_HWM}" ]]; then
  EMIT_ENV+=("PERF_SINGLE_HWM=${SINGLE_HWM}")
fi
if [[ -n "${SINGLE_SNDHWM}" ]]; then
  EMIT_ENV+=("PERF_SINGLE_SNDHWM=${SINGLE_SNDHWM}")
fi
if [[ -n "${SINGLE_RCVHWM}" ]]; then
  EMIT_ENV+=("PERF_SINGLE_RCVHWM=${SINGLE_RCVHWM}")
fi
if [[ -n "${SINGLE_SNDBUF}" ]]; then
  EMIT_ENV+=("PERF_SINGLE_SNDBUF=${SINGLE_SNDBUF}")
fi
if [[ -n "${SINGLE_RCVBUF}" ]]; then
  EMIT_ENV+=("PERF_SINGLE_RCVBUF=${SINGLE_RCVBUF}")
fi

set +e
env "${EMIT_ENV[@]}" python3 "${EMITTER}" "${EMIT_ARGS[@]}"
status=$?
set -e

SHOW_TOTAL_TIME=1
exit "${status}"
