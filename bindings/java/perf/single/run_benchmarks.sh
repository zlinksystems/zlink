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
SNDTIMEO_MS="${PERF_SINGLE_SNDTIMEO_MS:-200}"
RCVTIMEO_OPTION=""
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1, PERF_TRANSPORT_TRANSITION_MS.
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
  --rcvtimeo N           Receive timeout for the remaining messages of a one-way batch (ms).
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
    --sndtimeo|--send-timeout-ms) SNDTIMEO_MS="${2:-}"; shift ;;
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

for numeric_opt in RUNS DURATION; do
  value="${!numeric_opt}"
  if [[ ! "${value}" =~ ^[0-9]+$ || ! "${value}" =~ [1-9] ]]; then
    echo "${numeric_opt,,} must be >= 1" >&2
    exit 1
  fi
  printf -v "${numeric_opt}" '%d' "$((10#${value}))"
done

TIMEOUT_SECONDS="$((DURATION * 6 + 15))"
if (( TIMEOUT_SECONDS < 30 )); then
  TIMEOUT_SECONDS=30
fi
TIMEOUT_SECONDS="${PERF_SINGLE_TIMEOUT_SECONDS:-${TIMEOUT_SECONDS}}"
if [[ ! "${TIMEOUT_SECONDS}" =~ ^[0-9]+$ || ! "${TIMEOUT_SECONDS}" =~ [1-9] ]]; then
  echo "PERF_SINGLE_TIMEOUT_SECONDS must be >= 1" >&2
  exit 1
fi

RCVTIMEO_MS="${RCVTIMEO_OPTION:-${PERF_SINGLE_RCVTIMEO_MS:-200}}"
PUBSUB_RCVTIMEO_MS="${RCVTIMEO_OPTION:-${PERF_SINGLE_PUBSUB_RCVTIMEO_MS:-${RCVTIMEO_MS}}}"
for numeric_opt in SNDTIMEO_MS RCVTIMEO_MS TRANSPORT_TRANSITION_MS; do
  value="${!numeric_opt}"
  if [[ -n "${value}" && ! "${value}" =~ ^[0-9]+$ ]]; then
    echo "${numeric_opt,,} must be >= 0" >&2
    exit 1
  fi
done

if [[ "${PATTERN}" == "ALL" ]]; then
  PATTERN="PAIR,PUBSUB,DEALER_DEALER,DEALER_ROUTER,DEALER_ROUTER_REQREP,ROUTER_ROUTER,ROUTER_ROUTER_REQREP"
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

filter_transports_for_pattern() {
  local pattern="$1"
  local transports_csv="$2"
  python3 - "${pattern}" "${transports_csv}" <<'PY'
import sys

items = [item.strip() for item in sys.argv[2].split(",") if item.strip()]
allowed = {"tcp", "tls", "ws", "wss", "inproc", "ipc"}
print(",".join(item for item in items if item in allowed))
PY
}

trim_csv() {
  printf '%s' "$1" | awk -F',' '{for (i=1; i<=NF; ++i) {gsub(/^[[:space:]]+|[[:space:]]+$/, "", $i); printf "%s%s", (i>1?",":""), $i}}'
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

require_java25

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
tmp_failures="$(mktemp)"
tmp_socket_options="$(mktemp)"
tmp_stderr="$(mktemp)"
tmp_plan="$(mktemp)"
tmp_cooldowns="$(mktemp)"
trap 'rm -f "${tmp_metrics}" "${tmp_failures}" "${tmp_socket_options}" "${tmp_stderr}" "${tmp_plan}" "${tmp_cooldowns}"' EXIT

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

expected_result_lines=0
actual_result_lines=0
unsupported_count=0
skip_count=0
warmup_ms=""

record_failure() {
  local pattern="$1"
  local transport="$2"
  local size="$3"
  local run="$4"
  local reason="$5"
  printf '%s,%s,%s,%s,%s\n' \
    "${pattern}" "${transport}" "${size}" "${run}" "${reason}" >> "${tmp_failures}"
}

IFS=',' read -r -a patterns <<< "$(trim_csv "${PATTERN}")"
IFS=',' read -r -a msg_sizes <<< "$(trim_csv "${MSG_SIZES}")"

# Record the planned cases and report order before running any of them.
for pattern in "${patterns[@]}"; do
  current_transports="${TRANSPORTS:-$(default_transports)}"
  current_transports="$(filter_transports_for_pattern "${pattern}" "${current_transports}")"
  if [[ -z "${current_transports}" ]]; then
    continue
  fi
  IFS=',' read -r -a transports <<< "${current_transports}"
  printf '%s\t%s\n' "${pattern}" "${current_transports}" >> "${tmp_plan}"
  expected_result_lines=$((expected_result_lines + ${#transports[@]} * ${#msg_sizes[@]} * RUNS * 5))
done

while IFS=$'\t' read -r pattern current_transports; do
  IFS=',' read -r -a transports <<< "${current_transports}"
  for transport_index in "${!transports[@]}"; do
    transport="${transports[$transport_index]}"
    echo "    Testing ${transport}:"
    for size in "${msg_sizes[@]}"; do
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
        grep '^SOCKET_OPTIONS,' "${tmp_stderr}" >> "${tmp_socket_options}" || true
        if [[ -z "${warmup_ms}" ]]; then
          warmup_ms="$(sed -n 's/^WARMUP_MS,\([0-9][0-9]*\)$/\1/p' "${tmp_stderr}")"
        fi
        grep -vE '^(SOCKET_OPTIONS|WARMUP_MS),' "${tmp_stderr}" >&2 || true
        if (( RUNS > 1 )); then
          printf '      run %s/%s:\n' "${run}" "${RUNS}"
        fi
        if [[ "${status}" -eq 124 ]]; then
          reason="timeout_after_${TIMEOUT_SECONDS}s"
        elif [[ "${output}" == UNSUPPORTED,* ]]; then
          unsupported_count=$((unsupported_count + 1))
          continue
        elif [[ "${output}" == SKIP,* ]]; then
          skip_count=$((skip_count + 1))
          continue
        elif [[ "${status}" -ne 0 ]]; then
          reason="$(failure_reason_from_output "${output}")"
        else
          if metrics="$(awk -F',' -v pattern="${pattern}" -v transport="${transport}" \
            -v size="${size}" -v run="${run}" -v names="${metrics_regex}" '
            $1 == "RESULT" && $2 == "current" && $3 == toupper(pattern) &&
              $4 == tolower(transport) && $5 == size && $6 ~ names {
                if (seen[$6]++) duplicate = 1
                metrics[++count] = pattern "," transport "," size "," run "," $6 "," $7
              }
            END {
              if (duplicate || count != 5) exit 1
              for (i = 1; i <= count; i++) print metrics[i]
            }' <<< "${output}")"; then
            printf '%s\n' "${metrics}" >> "${tmp_metrics}"
            actual_result_lines=$((actual_result_lines + 5))
            continue
          fi
          reason="missing_required_result_lines"
        fi
        record_failure "${pattern}" "${transport}" "${size}" "${run}" "${reason}"
        printf 'Failed %s %s %sB (run %s, exit %s) %s\n' \
          "${pattern}" "${transport}" "${size}" "${run}" "${status}" "${reason}" >&2
        if [[ "${PERF_FAIL_FAST:-0}" == "1" ]]; then
          break 4
        fi
        break
      done
    done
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
        printf '%s\t%s\t%s\n' "${pattern}" "${transport_index}" "${cooldown_ms}" >> "${tmp_cooldowns}"
      fi
    fi
  done
done < "${tmp_plan}"

expected_result_lines=$((expected_result_lines - (unsupported_count + skip_count) * 5))

python_status=0
commit_sha="$(git -C "${REPO_DIR}" rev-parse --short HEAD 2>/dev/null || echo unknown)"
python3 - "${ROOT_DIR}/report_common.py" "${tmp_metrics}" "${tmp_failures}" "${tmp_socket_options}" "${tmp_plan}" "${tmp_cooldowns}" "${report}" "${MSG_SIZES}" \
  "${RUNS}" "${DURATION}" "${TIMEOUT_SECONDS}" "${PIN_CPU}" "${expected_result_lines}" "${actual_result_lines}" \
  "${unsupported_count}" "${skip_count}" "${IO_THREADS}" "${SNDTIMEO_MS}" "${RCVTIMEO_MS}" \
  "${PUBSUB_RCVTIMEO_MS}" "${BATCH_OPTION}" "${OUTPUT_PATH}" \
  "${PERF_FAIL_FAST:-0}" "${commit_sha}" "${ZLINK_CORE_SOURCE}" "${ZLINK_CORE_VERSION}" \
  "${CORE_RUNTIME}" "${warmup_ms}" <<'PY' || python_status=$?
import csv
import math
import os
import sys
from collections import defaultdict
from pathlib import Path

(
    helper_path, metrics_path, failures_path, socket_options_path, plan_path, cooldowns_path,
    report_path, msg_sizes_csv, runs, duration, timeout_seconds,
    pin_cpu, expected_result_lines, actual_result_lines, unsupported_count,
    skip_count, io_threads, sndtimeo_ms, rcvtimeo_ms, pubsub_rcvtimeo_ms, batch_option,
    output_path, fail_fast, commit_sha, core_source, core_version, core_runtime, warmup_ms,
) = sys.argv[1:]
sys.path.insert(0, str(Path(helper_path).resolve().parent))
from report_common import load_failures

runs = int(runs)
expected_result_lines = int(expected_result_lines)
actual_result_lines = int(actual_result_lines)
all_metrics = ["throughput", "bandwidth", "latency", "latency_p95", "latency_p99"]

# Iteration plan (pattern -> ordered transports), preserving benchmark order.
plan = []
with open(plan_path, encoding="utf-8") as f:
    for raw in f:
        raw = raw.rstrip("\n")
        if not raw or "\t" not in raw:
            continue
        pat, tr_csv = raw.split("\t", 1)
        transports = [t.strip() for t in tr_csv.split(",") if t.strip()]
        plan.append((pat, transports))

with open(cooldowns_path, newline="", encoding="utf-8") as f:
    cooldowns = {(pat, int(idx)): ms for pat, idx, ms in csv.reader(f, delimiter="\t")}

rows = defaultdict(lambda: defaultdict(list))
plan_sizes = []
with open(metrics_path, newline="", encoding="utf-8") as f:
    for pattern, transport, size, run, metric, value in csv.reader(f):
        key = (pattern, transport, int(size))
        if int(size) not in plan_sizes:
            plan_sizes.append(int(size))
        try:
            rows[key][metric].append(float(value))
        except ValueError:
            rows[key][metric].append(math.nan)
plan_sizes.sort()

failures = load_failures(failures_path)

with open(socket_options_path, newline="", encoding="utf-8") as f:
    socket_options = dict.fromkeys(tuple(row[1:]) for row in csv.reader(f))


def median(values):
    usable = [v for v in values if not math.isnan(v)]
    if not usable:
        return math.nan
    usable.sort()
    mid = len(usable) // 2
    if len(usable) % 2 == 1:
        return usable[mid]
    return (usable[mid - 1] + usable[mid]) / 2.0


# Median-aggregate per combo (matches C statistics.median over runs).
combo = {}
for pattern, transports in plan:
    for transport in transports:
        for size in plan_sizes:
            key = (pattern, transport, size)
            mv = {m: median(rows[key].get(m, [])) for m in all_metrics}
            if any(math.isnan(mv[m]) for m in all_metrics):
                continue
            combo[key] = mv

lines = []


def emit(line=""):
    lines.append(line)


# ---- C: format_throughput / format_bandwidth / format_latency_ms ----
def fmt_tp(pattern, value):
    unit = "Kops/s" if pattern.endswith("_REQREP") else "Kmsg/s"
    return f"{value / 1e3:6.2f} {unit}"


def fmt_bw(value):
    return f"{value:8.2f} MB/s"


def fmt_lat(value):
    return f"{value:8.3f} ms"


def table_header():
    return (
        "| Size     |       Throughput |    Bandwidth |  Lat.Mean(ms) |"
        "   Lat.P95(ms) |   Lat.P99(ms) |"
    )


def table_separator():
    return (
        "|----------|------------------|--------------|--------------|--------------|"
        "--------------|"
    )


def table_row(pattern, size, mv):
    tp_s = fmt_tp(pattern, mv["throughput"])
    bw_s = fmt_bw(mv["bandwidth"])
    lat_s = fmt_lat(mv["latency"])
    lat95_s = fmt_lat(mv["latency_p95"])
    lat99_s = fmt_lat(mv["latency_p99"])
    return (
        f"| {f'{size}B':<8} | {tp_s:>16} | {bw_s:>12} | {lat_s:>12} | "
        f"{lat95_s:>12} | {lat99_s:>12} |"
    )


def emit_options(label):
    emit(f"## Effective Options ({label})")
    emit("- lang: java")
    emit("- suite: single")
    emit(f"- runs: {runs}")
    emit(f"- duration_seconds: {duration}")
    emit(f"- warmup_ms: {warmup_ms or 'unavailable'}")
    batch = batch_option or os.environ.get("PERF_SINGLE_BATCH") or "pattern- and size-based default"
    emit(f"- batch: {batch}")
    emit(f"- part_count: {os.environ['PERF_PART_COUNT']}")
    emit(f"- timeout_seconds: {timeout_seconds}")
    emit(f"- fail_fast: {fail_fast}")
    emit(f"- pin_cpu: {pin_cpu}")
    emit(f"- io_threads: {io_threads or '1'}")
    emit(f"- io_threads_diagnostic: {'yes' if io_threads else 'no'}")
    emit(f"- sndtimeo_ms: {sndtimeo_ms}")
    emit(f"- rcvtimeo_ms: {rcvtimeo_ms}")
    emit(f"- pubsub_rcvtimeo_ms: {pubsub_rcvtimeo_ms}")
    all_tr = sorted({t for _, trs in plan for t in trs})
    emit(f"- patterns: {','.join(p for p, _ in plan)}")
    emit(f"- transports: {','.join(all_tr) if all_tr else 'none'}")
    emit(f"- msg_sizes: {msg_sizes_csv}")


PATTERN_SEPARATOR = "=" * 79

# Leading blank line then start options (matches C print("\n## Effective ...")).
emit("")
emit(f"META,commit,{commit_sha}")
emit(f"META,core_source,{core_source}")
emit(f"META,core_version,{core_version}")
emit(f"META,core_runtime,{core_runtime}")
emit("")
emit_options("start")

first_pattern = True
for pattern, transports in plan:
    if not first_pattern:
        emit("")
        emit(PATTERN_SEPARATOR)
        emit("")
    first_pattern = False
    direction = "request/reply" if pattern.endswith("_REQREP") else "one-way"
    emit(f"## PATTERN: {pattern} ({direction})")
    emit(f"  > Benchmarking current for {pattern}...")
    for t_idx, transport in enumerate(transports):
        emit(f"    Testing {transport}:")
        emit(f"      {table_header()}")
        emit(f"      {table_separator()}")
        for size in plan_sizes:
            mv = combo.get((pattern, transport, size))
            if mv is None:
                continue
            emit(f"      {table_row(pattern, size, mv)}")
        emit(f"    Testing {transport}: Done")
        cooldown_ms = cooldowns.get((pattern, t_idx))
        if cooldown_ms:
            emit(f"    [transport cooldown {cooldown_ms}ms]")

all_failures = []
for f_pattern, f_transport, f_size, f_run, f_reason in failures:
    all_failures.append((f_pattern, f_transport, f_size, f_reason))
if all_failures:
    emit("")
    emit("## Failures")
    for f_pattern, f_transport, f_size, f_reason in all_failures:
        emit(f"- {f_pattern} current {f_transport} {f_size}B: {f_reason}")

emit("")
emit("## Socket Options")
emit("| Pattern | Transport | Size(B) | Batch | Socket | SNDHWM | RCVHWM |")
emit("|---------|-----------|---------|-------|--------|--------|--------|")
for row in socket_options:
    emit("| " + " | ".join(row) + " |")

emit("")
emit_options("result")

has_results = bool(combo)
if has_results:
    emit("")
    emit("## Result Data")
    for key in sorted(combo.keys()):
        p, tr, sz = key
        mv = combo[key]
        for metric in all_metrics:
            precision = 6 if metric.startswith("latency") else 3
            emit(f"RESULT,current,{p},{tr},{sz},{metric},{mv[metric]:.{precision}f}")

status = "complete" if expected_result_lines == actual_result_lines else "partial"
success_count = actual_result_lines // len(all_metrics)
fail_count = len(failures)
emit("")
emit("## Completion")
emit(f"- success: {success_count}")
emit(f"- unsupported: {unsupported_count}")
emit(f"- skip: {skip_count}")
emit(f"- fail: {fail_count}")
emit(f"- status: {status}")
emit(f"- expected_result_lines: {expected_result_lines}")
emit(f"- actual_result_lines: {actual_result_lines}")
emit("")
emit(f"Saved result file: {Path(report_path).resolve()} (status={status})")

text = "\n".join(lines) + "\n"
with open(report_path, "w", encoding="utf-8") as fh:
    fh.write(text)
if output_path:
    with open(output_path, "a", encoding="utf-8") as fh:
        fh.write(text)
sys.stdout.write(text)
sys.exit(0 if status == "complete" else 1)
PY

prune_reports "${RESULTS_ROOT}/single/report"
if [[ -n "${OUTPUT_PATH}" ]]; then
  echo "saved report: ${report}" | tee -a "${OUTPUT_PATH}"
else
  echo "saved report: ${report}"
fi
exit "${python_status}"
