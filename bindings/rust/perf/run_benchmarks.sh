#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
REPO_DIR="$(cd "${PROJECT_DIR}/../.." && pwd)"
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
if [[ "${ZLINK_CORE_RELEASE_MODE}" -eq 1 ]]; then
    CORE_BUILD_DIR="${ZLINK_CORE_PACKAGE_PREFIX}"
else
    CORE_BUILD_DIR="${REPO_DIR}/core/build"
fi
CORE_LIB_DIR="${CORE_BUILD_DIR}/lib"
CORE_LIB="${CORE_LIB_DIR}/libzlink.so"
PERF_REPORT_PY="${REPO_DIR}/bindings/python/perf/perf_report.py"
START_SECONDS="$(date +%s)"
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
source "$HOME/.cargo/env" 2>/dev/null || true
export RUSTFLAGS="${RUSTFLAGS:+${RUSTFLAGS} }-Awarnings"

# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1 (PR #6755)
readonly SINGLE_WS_TO_INPROC_COOLDOWN_MS=30000
# Use the same default as standalone Rust binaries so the report reflects their configuration.
IFS= read -r SINGLE_SOCKET_TIMEOUT_MS < "${SCRIPT_DIR}/single/socket_timeout_ms"
readonly SINGLE_SOCKET_TIMEOUT_MS
# doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3
IFS= read -r SINGLE_WARMUP_MS < "${SCRIPT_DIR}/single/warmup_ms"
readonly SINGLE_WARMUP_MS

# -- Defaults (matching core/perf) -------------------------------------------
PATTERN="ALL"
DURATION="${PERF_SINGLE_DURATION_SECONDS:-5}"
PART_COUNT="${PERF_PART_COUNT:-2}"
MSG_SIZES="${PERF_MSG_SIZES:-64,256,1024,4096,16384,65536}"
TRANSPORTS="${PERF_TRANSPORTS:-}"
RUNS="${PERF_RUNS:-1}"
RESULTS_ROOT="${PERF_RESULTS_DIR:-${SCRIPT_DIR}/results}"
RESULTS_TAG="${PERF_RESULTS_TAG:-}"
OUTPUT_FILE=""
SMOKE=0
REUSE_BUILD=0
CLEAN_BUILD=0
PIN_CPU="${PERF_TASKSET:-0}"
BUILD_DIR=""
IO_THREADS="${PERF_IO_THREADS:-}"
BATCH="${PERF_SINGLE_BATCH:-}"
MANUAL_SOCKET_OPTIONS=0
HWM="${PERF_SINGLE_HWM:-0}"
SEND_HWM="${PERF_SINGLE_SNDHWM:-}"
RECV_HWM="${PERF_SINGLE_RCVHWM:-}"
SNDBUF="${PERF_SINGLE_SNDBUF:--1}"
RCVBUF="${PERF_SINGLE_RCVBUF:--1}"
SNDTIMEO_MS="${PERF_SINGLE_SNDTIMEO_MS:-${SINGLE_SOCKET_TIMEOUT_MS}}"
RCVTIMEO_MS="${PERF_SINGLE_RCVTIMEO_MS:-${SINGLE_SOCKET_TIMEOUT_MS}}"

print_help() {
    cat <<'EOF'
Usage: bindings/rust/perf/run_benchmarks.sh [options]

Options:
  -h, --help
  --pattern NAME
  --duration N
  --part-count N          Application frame count per measured message (1 or 2; default: 2).
  --msg-sizes LIST
  --transports LIST
  --runs N
  --smoke
  --build-dir PATH
  --reuse-build
  --clean-build
  --pin-cpu
  --io-threads N
  --batch N               Override N or N_rr (takes precedence over PERF_SINGLE_BATCH).
                          See doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 for batch
                          defaults and supported REQREP sizes.
  --hwm N                 Diagnostic HWM fallback (default: 0).
  --send-hwm N            Diagnostic SNDHWM override.
  --recv-hwm N            Diagnostic RCVHWM override.
  --buf SIZE, --sndbuf SIZE, --rcvbuf SIZE
                          Rust supports the OS buffer default (-1).
                          HWM and buffer flags require
                          PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1.
  --sndtimeo N
  --rcvtimeo N
  --send-timeout-ms N
  --recv-timeout-ms N
  --results-dir PATH
  --results-tag NAME
  --output PATH
  --core-version VERSION  Download and use the specified released Core version.

Transport cooldown follows PERF_TRANSPORT_TRANSITION_MS in
doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1.

By default the current workspace Core (core/build) is used; pass --core-version
to fetch and use a released Core runtime instead.
EOF
}

# -- Parse CLI options -------------------------------------------------------
while [[ $# -gt 0 ]]; do
    case "$1" in
        -h|--help)
            print_help
            exit 0
            ;;
        --pattern)   PATTERN="$2";   shift 2 ;;
        --duration)  DURATION="$2";  shift 2 ;;
        --part-count) PART_COUNT="$2"; shift 2 ;;
        --msg-sizes) MSG_SIZES="$2"; shift 2 ;;
        --transports) TRANSPORTS="$2"; shift 2 ;;
        --runs)      RUNS="$2";      shift 2 ;;
        --smoke)     SMOKE=1;         shift ;;
        --build-dir) BUILD_DIR="$2"; shift 2 ;;
        --io-threads) IO_THREADS="$2"; shift 2 ;;
        --batch) BATCH="$2"; shift 2 ;;
        --hwm) MANUAL_SOCKET_OPTIONS=1; HWM="$2"; shift 2 ;;
        --send-hwm) MANUAL_SOCKET_OPTIONS=1; SEND_HWM="$2"; shift 2 ;;
        --recv-hwm) MANUAL_SOCKET_OPTIONS=1; RECV_HWM="$2"; shift 2 ;;
        --buf) MANUAL_SOCKET_OPTIONS=1; SNDBUF="$2"; RCVBUF="$2"; shift 2 ;;
        --sndbuf) MANUAL_SOCKET_OPTIONS=1; SNDBUF="$2"; shift 2 ;;
        --rcvbuf) MANUAL_SOCKET_OPTIONS=1; RCVBUF="$2"; shift 2 ;;
        --sndtimeo|--send-timeout-ms) SNDTIMEO_MS="$2"; shift 2 ;;
        --rcvtimeo|--recv-timeout-ms) RCVTIMEO_MS="$2"; shift 2 ;;
        --results-dir) RESULTS_ROOT="$2"; shift 2 ;;
        --results-tag) RESULTS_TAG="$2"; shift 2 ;;
        --output)    OUTPUT_FILE="$2"; shift 2 ;;
        --reuse-build) REUSE_BUILD=1; shift ;;
        --clean-build) CLEAN_BUILD=1; shift ;;
        --pin-cpu) PIN_CPU=1; shift ;;
        --core-version) shift 2 ;;
        --core-version=*) shift ;;
        *)           echo "unknown option: $1" >&2; exit 1 ;;
    esac
done

if [[ "${PART_COUNT}" != "1" && "${PART_COUNT}" != "2" ]]; then
    echo "--part-count must be 1 or 2" >&2
    exit 1
fi
export PERF_PART_COUNT="${PART_COUNT}"

for value in "${DURATION}" "${RUNS}" ${BATCH:+"${BATCH}"}; do
    if [[ ! "${value}" =~ ^[1-9][0-9]*$ ]]; then
        echo "duration, runs, and batch must be positive integers" >&2
        exit 1
    fi
done
PUBSUB_RCVTIMEO_MS="${PERF_SINGLE_PUBSUB_RCVTIMEO_MS:-${RCVTIMEO_MS}}"
for value in "${SNDTIMEO_MS}" "${RCVTIMEO_MS}" "${PUBSUB_RCVTIMEO_MS}"; do
    if [[ ! "${value}" =~ ^0*[1-9][0-9]*$ ]]; then
        echo "send and receive timeouts must be positive integers in milliseconds" >&2
        exit 1
    fi
done

# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1
BIN_TIMEOUT_SECONDS=$((DURATION * 6 + 15))
if ((BIN_TIMEOUT_SECONDS < 30)); then
    BIN_TIMEOUT_SECONDS=30
fi
BIN_TIMEOUT_SECONDS="${PERF_SINGLE_TIMEOUT_SECONDS:-${BIN_TIMEOUT_SECONDS}}"
if [[ ! "${BIN_TIMEOUT_SECONDS}" =~ ^[1-9][0-9]*$ ]]; then
    echo "PERF_SINGLE_TIMEOUT_SECONDS must be a positive integer" >&2
    exit 1
fi

REPORT_SOCKET_OVERRIDE_ARGS=()
if [[ "${PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES:-0}" == "1" ]]; then
    REPORT_SOCKET_OVERRIDE_ARGS=(--allow-manual-socket-overrides)
    for value in "${HWM}" "${SEND_HWM:-0}" "${RECV_HWM:-0}"; do
        if [[ ! "${value}" =~ ^[0-9]+$ ]]; then
            echo "diagnostic HWM values must be unsigned integers" >&2
            exit 1
        fi
    done
    if [[ "${SNDBUF}" != "-1" || "${RCVBUF}" != "-1" ]]; then
        echo "Rust has no public SNDBUF/RCVBUF override" >&2
        exit 1
    fi
elif [[ "${MANUAL_SOCKET_OPTIONS}" == "1" ]]; then
    echo "HWM and buffer flags require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1" >&2
    exit 1
else
    HWM=0
    SEND_HWM=""
    RECV_HWM=""
    SNDBUF=-1
    RCVBUF=-1
fi

if [[ "${REUSE_BUILD}" -eq 1 && "${CLEAN_BUILD}" -eq 1 ]]; then
    echo "--reuse-build and --clean-build are mutually exclusive" >&2
    exit 1
fi

# -- Platform ----------------------------------------------------------------
case "$(uname -s)" in
    Linux*)  PLATFORM="linux" ;;
    Darwin*) PLATFORM="macos" ;;
    MINGW*|MSYS*|CYGWIN*) PLATFORM="windows" ;;
    *)       PLATFORM="linux" ;;
esac

default_transports_for_pattern() {
    if [[ "${PLATFORM}" == "windows" ]]; then
        printf '%s' "tcp,tls,ws,wss,inproc"
    else
        printf '%s' "tcp,tls,ws,wss,inproc,ipc"
    fi
}

TRANSPORTS="${TRANSPORTS:-$(default_transports_for_pattern)}"

is_supported_transport_for_pattern() {
    local transport="$2"
    case "${transport}" in
        tcp|tls|ws|wss|inproc|ipc)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

source "${SCRIPT_DIR}/core_runtime.sh"

TIMESTAMP="$(date +%Y%m%d_%H%M%S)"
TAG_SUFFIX=""
if [[ -n "${RESULTS_TAG}" ]]; then
    TAG_SUFFIX="_${RESULTS_TAG}"
fi
REPORT_DIR="${RESULTS_ROOT}/single/report"
REPORT_PREFIX="perf_rust_"
RESULTS_FILE="${REPORT_DIR}/${REPORT_PREFIX}single_${PLATFORM}_${TIMESTAMP}${TAG_SUFFIX}.txt"
if [[ "${SMOKE}" -eq 0 ]]; then
    mkdir -p "${REPORT_DIR}"
fi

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

sleep_millis() {
    local millis="${1:-0}"
    if [[ ! "${millis}" =~ ^[0-9]+$ ]] || ((10#${millis} == 0)); then
        return
    fi
    sleep "$((10#${millis} / 1000)).$(printf '%03d' "$((10#${millis} % 1000))")"
}

# -- Build -------------------------------------------------------------------
TARGET_DIR="${BUILD_DIR:-${CARGO_TARGET_DIR:-/tmp/zlink-rust-target/perf-single}}"
SINGLE_DIR="${TARGET_DIR}/release"

prepare_core_runtime

if [[ "${REUSE_BUILD}" -eq 0 ]]; then
    if [[ "${CLEAN_BUILD}" -eq 1 ]]; then
        (cd "${SCRIPT_DIR}/single" && CARGO_TARGET_DIR="${TARGET_DIR}" cargo clean --quiet)
    fi
    (cd "${SCRIPT_DIR}/single" && CARGO_TARGET_DIR="${TARGET_DIR}" cargo build --release --quiet)
elif [[ ! -x "${SINGLE_DIR}/perf_pair" ]]; then
    echo "existing single perf binaries not found for --reuse-build: ${SINGLE_DIR}" >&2
    exit 1
fi
TOTAL_TIME_ENABLED=1
[[ -n "${IO_THREADS}" ]] && export PERF_IO_THREADS="${IO_THREADS}"
export PERF_SINGLE_HWM="${HWM}"
export PERF_SINGLE_SNDHWM="${SEND_HWM}"
export PERF_SINGLE_RCVHWM="${RECV_HWM}"
export PERF_SINGLE_SNDTIMEO_MS="${SNDTIMEO_MS}"
export PERF_SINGLE_RCVTIMEO_MS="${RCVTIMEO_MS}"
export PERF_SINGLE_PUBSUB_RCVTIMEO_MS="${PUBSUB_RCVTIMEO_MS}"
BATCH_ARGS=()
if [[ -n "${BATCH}" ]]; then
    BATCH_ARGS=(--batch "${BATCH}")
fi

RUN_PREFIX=()
if [[ "${PIN_CPU}" -eq 1 ]]; then
    if [[ "$(uname -s)" != "Linux" ]]; then
        echo "--pin-cpu is only supported on Linux in this runner" >&2
        exit 1
    fi
    if ! command -v taskset >/dev/null 2>&1; then
        echo "--pin-cpu requires taskset" >&2
        exit 1
    fi
    allowed_cpus="$(taskset -pc "$$")"
    allowed_cpus="${allowed_cpus##*: }"
    RUN_PREFIX=("taskset" "-c" "${allowed_cpus%%[-,]*}")
fi

IFS=',' read -ra SIZE_LIST <<< "${MSG_SIZES}"

if [[ "${PATTERN}" == "ALL" ]]; then
    PATTERNS=(
        "PAIR" "PUBSUB" "DEALER_DEALER" "DEALER_ROUTER" "ROUTER_ROUTER"
        "DEALER_ROUTER_REQREP" "ROUTER_ROUTER_REQREP"
    )
else
    IFS=',' read -ra PATTERNS <<< "${PATTERN}"
fi
PATTERN_DISPLAY="$(IFS=','; printf '%s' "${PATTERNS[*]}")"

TMP_METRICS="$(mktemp)"
TMP_CASES="$(mktemp)"
TMP_STDERR="$(mktemp)"
TMP_SOCKET_OPTIONS="$(mktemp)"
cleanup() {
    local status=$?
    rm -f "${TMP_METRICS}" "${TMP_CASES}" "${TMP_STDERR}" "${TMP_SOCKET_OPTIONS}"
    print_total_time "${status}"
}
trap cleanup EXIT
METRICS_REGEX='^(throughput|bandwidth|latency|latency_p95|latency_p99)$'
previous_transport=""

stop_early=0
for pat in "${PATTERNS[@]}"; do
    if [[ "${stop_early}" -eq 1 ]]; then
        break
    fi
    BIN=""
    case "${pat}" in
        PAIR)            BIN="${SINGLE_DIR}/perf_pair" ;;
        PUBSUB)          BIN="${SINGLE_DIR}/perf_pubsub" ;;
        DEALER_DEALER)   BIN="${SINGLE_DIR}/perf_dealer_dealer" ;;
        DEALER_ROUTER)   BIN="${SINGLE_DIR}/perf_dealer_router" ;;
        ROUTER_ROUTER)   BIN="${SINGLE_DIR}/perf_router_router" ;;
        DEALER_ROUTER_REQREP) BIN="${SINGLE_DIR}/perf_dealer_router_reqrep" ;;
        ROUTER_ROUTER_REQREP) BIN="${SINGLE_DIR}/perf_router_router_reqrep" ;;
        *)               continue ;;
    esac
    IFS=',' read -ra TRANSPORT_LIST <<< "${TRANSPORTS}"
    declare -A SEEN_PATTERN_TRANSPORTS=()
    for transport in "${TRANSPORT_LIST[@]}"; do
        if [[ "${stop_early}" -eq 1 ]]; then
            break
        fi
        if [[ -n "${SEEN_PATTERN_TRANSPORTS[${transport}]:-}" ]] || ! is_supported_transport_for_pattern "${pat}" "${transport}"; then
            continue
        fi
        SEEN_PATTERN_TRANSPORTS["${transport}"]=1
        if [[ "${PLATFORM}" == "windows" && "${transport}" == "ipc" ]]; then
            printf 'SKIP,current,%s,%s,windows_ipc_unsupported\n' "${pat}" "${transport}"
            for size in "${SIZE_LIST[@]}"; do
                printf '%s,%s,%s,skip,skip (windows_ipc_unsupported)\n' \
                    "${pat}" "${transport}" "${size}" >> "${TMP_CASES}"
            done
            continue
        fi
        if [[ -n "${previous_transport}" && "${previous_transport}" != "${transport}" ]]; then
            transition_ms="${PERF_TRANSPORT_TRANSITION_MS:-3000}"
            if [[ "${transport}" == "inproc" && "${previous_transport}" =~ ^wss?$ ]]; then
                if [[ ! "${transition_ms}" =~ ^[0-9]+$ ]] ||
                    ((10#${transition_ms} < SINGLE_WS_TO_INPROC_COOLDOWN_MS)); then
                    transition_ms="${SINGLE_WS_TO_INPROC_COOLDOWN_MS}"
                fi
            fi
            sleep_millis "${transition_ms}"
        fi
        previous_transport="${transport}"
        for size in "${SIZE_LIST[@]}"; do
            if [[ "${stop_early}" -eq 1 ]]; then
                break
            fi
            case_status="success"
            case_reason=""
            case_metrics=()
            for run in $(seq 1 "${RUNS}"); do
                if OUTPUT="$(timeout "${BIN_TIMEOUT_SECONDS}s" "${RUN_PREFIX[@]}" "${BIN}" \
                    --pattern "${pat}" \
                    --transport "${transport}" \
                    --msg-size "${size}" \
                    --duration "${DURATION}" "${BATCH_ARGS[@]}" 2>"${TMP_STDERR}")"; then
                    rc=0
                else
                    rc=$?
                    case_status="fail"
                    if [[ "${rc}" -eq 124 ]]; then
                        case_reason="timeout"
                    else
                        case_reason="binary_exit=${rc}"
                    fi
                fi
                awk -v prefix="${pat},${transport},${size},${run}," \
                    '/^SOCKET_OPTIONS,/ { print prefix $0 }' "${TMP_STDERR}" \
                    >> "${TMP_SOCKET_OPTIONS}"
                if [[ "${rc}" -ne 0 ]]; then
                    printf '%s %s %sB run %s failed (rc=%s)\n' "${pat}" "${transport}" "${size}" "${run}" "${rc}" >&2
                    sed '/^SOCKET_OPTIONS,/d' "${TMP_STDERR}" >&2
                fi
                unsupported_line="$(printf '%s\n' "${OUTPUT}" | awk -F',' '/^UNSUPPORTED,/ {print; exit}')"
                if [[ -n "${unsupported_line}" ]]; then
                    case_status="unsupported"
                    case_reason="${unsupported_line}"
                    break
                fi
                if [[ "${case_status}" == "fail" ]]; then
                    break
                fi
                REQUIRED_COUNT="$(printf '%s\n' "${OUTPUT}" | awk -F',' '/^RESULT,/ && ($6=="throughput" || $6=="bandwidth" || $6=="latency" || $6=="latency_p95" || $6=="latency_p99") {count++} END {print count+0}')"
                if [[ "${REQUIRED_COUNT}" -ne 5 ]]; then
                    case_status="fail"
                    case_reason="missing_required_result_lines run=${run}"
                    break
                fi
                while IFS= read -r line; do
                    [[ "${line}" == RESULT,* ]] || continue
                    IFS=',' read -r tag lib result_pattern result_transport result_size metric value <<< "${line}"
                    [[ "${metric}" =~ ${METRICS_REGEX} ]] || continue
                    case_metrics+=("${pat},${transport},${size},${run},${metric},${value}")
                done <<< "${OUTPUT}"
            done
            if [[ "${case_status}" == "success" ]]; then
                printf '%s\n' "${case_metrics[@]}" >> "${TMP_METRICS}"
            fi
            case_reason="${case_reason//\"/\"\"}"
            printf '%s,%s,%s,%s,"%s"\n' "${pat}" "${transport}" "${size}" "${case_status}" "${case_reason}" >> "${TMP_CASES}"
            if [[ "${PERF_FAIL_FAST:-0}" == "1" && "${case_status}" == "fail" ]]; then
                stop_early=1
                break
            fi
        done
    done
done

if [[ "${SMOKE}" -eq 1 ]]; then
    SMOKE_CASES="$(awk -F',' '$4 != "skip" { count++ } END { print count + 0 }' "${TMP_CASES}")"
    SMOKE_NON_SUCCESS="$(awk -F',' '$4 != "success" && $4 != "skip" { count++ } END { print count + 0 }' "${TMP_CASES}")"
    if [[ ! -s "${TMP_CASES}" || "${SMOKE_NON_SUCCESS}" -ne 0 ]]; then
        echo "SMOKE FAIL cases=${SMOKE_CASES} non_success=${SMOKE_NON_SUCCESS}" >&2
        exit 1
    fi
    echo "SMOKE PASS cases=${SMOKE_CASES} pattern=${PATTERN} transports=${TRANSPORTS:-default}"
    exit 0
fi

core_revision=""
core_build_type=""
if [[ "${ZLINK_CORE_RELEASE_MODE}" -eq 1 ]]; then
    core_prefix="$(dirname "$(dirname "${PERF_CORE_RUNTIME}")")"
    core_manifest="${core_prefix}/share/zlink/core-package-provenance.json"
    if [[ -f "${core_manifest}" ]]; then
        core_revision="$(python3 -c 'import json, sys
with open(sys.argv[1], encoding="utf-8") as manifest:
    package = json.load(manifest)
if package.get("runtime", {}).get("path") == sys.argv[2]:
    print(package.get("source", {}).get("revision") or "")
' "${core_manifest}" "${PERF_CORE_RUNTIME#"${core_prefix}/"}")"
    fi
    # Use the CMake configuration for the imported library matching this runtime.
    core_build_type="$(awk -v library="/lib/${PERF_CORE_RUNTIME##*/}\"" '
        $1 ~ /^IMPORTED_LOCATION_/ && substr($2, length($2)-length(library)+1) == library {
            sub(/^IMPORTED_LOCATION_/, "", $1); print $1
        }
    ' "${core_prefix}"/lib/cmake/zlink/zlinkTargets-*.cmake 2>/dev/null | sort -u)" || core_build_type=""
    case "${core_build_type}" in
        RELEASE) core_build_type=Release ;;
        DEBUG) core_build_type=Debug ;;
        RELWITHDEBINFO) core_build_type=RelWithDebInfo ;;
        MINSIZEREL) core_build_type=MinSizeRel ;;
        *$'\n'*) core_build_type="" ;;
    esac
else
    core_revision="$(git -C "${PERF_CORE_SOURCE_DIR}" rev-parse HEAD 2>/dev/null)" || core_revision=""
    if [[ -n "${core_revision}" && -n "$(git -C "${PERF_CORE_SOURCE_DIR}" status --porcelain)" ]]; then
        core_revision+="-dirty"
    fi
    if [[ -f "${PERF_CORE_CMAKE_CACHE}" ]]; then
        core_build_type="$(sed -n 's/^CMAKE_BUILD_TYPE:STRING=//p' "${PERF_CORE_CMAKE_CACHE}")"
    fi
fi

report_rc=0
PYTHONDONTWRITEBYTECODE=1 python3 "${PERF_REPORT_PY}" render-single \
  --metrics "${TMP_METRICS}" \
  --cases "${TMP_CASES}" \
  --report "${RESULTS_FILE}" \
  --patterns "${PATTERN_DISPLAY}" \
  --transports "${TRANSPORTS}" \
  --msg-sizes "${MSG_SIZES}" \
  --runs "${RUNS}" \
  --duration "${DURATION}" \
  --timeout-seconds "${BIN_TIMEOUT_SECONDS}" \
  --build-type "${core_build_type:-unknown}" \
  --core-revision "${core_revision:-unknown}" \
  --results-tag "${RESULTS_TAG}" \
  --output "${OUTPUT_FILE}" \
  --pin-cpu "${PIN_CPU}" \
  --io-threads "${IO_THREADS}" \
  --batch "${BATCH}" \
  --hwm "${HWM}" \
  --send-hwm "${SEND_HWM}" \
  --recv-hwm "${RECV_HWM}" \
  --sndbuf "${SNDBUF}" \
  --rcvbuf "${RCVBUF}" \
  --socket-options "${TMP_SOCKET_OPTIONS}" \
  --sndtimeo-ms "${SNDTIMEO_MS}" \
  --rcvtimeo-ms "${RCVTIMEO_MS}" \
  --pubsub-rcvtimeo-ms "${PUBSUB_RCVTIMEO_MS}" \
  --warmup-ms "${SINGLE_WARMUP_MS}" "${REPORT_SOCKET_OVERRIDE_ARGS[@]}" \
  --elapsed-seconds "${SECONDS}" \
  --lang rust \
  --fail-fast "${PERF_FAIL_FAST:-0}" || report_rc=$?

prune_reports "${REPORT_DIR}"
exit "${report_rc}"
