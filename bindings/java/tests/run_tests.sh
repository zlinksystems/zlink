#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export ZLINK_CORE_SOURCE="${ZLINK_CORE_SOURCE:-local}"
JAVA_CORE_INCLUDE_OVERRIDE="${ZLINK_CORE_INCLUDE_DIR:-}"
JAVA_CORE_LIB_OVERRIDE="${ZLINK_CORE_LIB_DIR:-}"
source "${ROOT_DIR}/../tools/local_core_runtime.sh"
if [[ "${ZLINK_CORE_SOURCE}" == "local" \
      && -n "${JAVA_CORE_INCLUDE_OVERRIDE}" \
      && -n "${JAVA_CORE_LIB_OVERRIDE}" ]]; then
  [[ "${JAVA_CORE_INCLUDE_OVERRIDE}" == /* \
      && "${JAVA_CORE_LIB_OVERRIDE}" == /* ]] || {
    echo "Java local Core include/lib overrides must be absolute" >&2
    exit 2
  }
  export ZLINK_CORE_INCLUDE_DIR="${JAVA_CORE_INCLUDE_OVERRIDE}"
  export ZLINK_CORE_LIB_DIR="${JAVA_CORE_LIB_OVERRIDE}"
  ZLINK_LOCAL_CORE_RUNTIME="${ZLINK_CORE_LIB_DIR}/libzlink.so"
  if [[ "$(uname -s 2>/dev/null || true)" == Darwin* ]]; then
    ZLINK_LOCAL_CORE_RUNTIME="${ZLINK_CORE_LIB_DIR}/libzlink.dylib"
  fi
fi
zlink_export_local_core_runtime
if [[ "${ZLINK_CORE_SOURCE}" == "release" && "${ZLINK_CORE_PACKAGE_PREFIX:-}" != /* ]]; then
  echo "ZLINK_CORE_PACKAGE_PREFIX must name the approved Core 1.32.0 install prefix" >&2
  exit 2
fi
TASKS=(
  ":test"
  ":integrationTest"
  ":zlink-ext-netty:test"
  ":kotlin-contract-test:test"
  ":perf-multi:test"
)
if [[ "$(uname -s)" == Linux ]]; then
  TASKS+=(":comparison-java:testComparisonTarget" ":comparison-kotlin:testComparisonTarget")
fi
LOG_DIR="${ROOT_DIR}/build/test-runner-logs"

cd "${ROOT_DIR}"
mkdir -p "${LOG_DIR}"

failures=0
timeout_seconds=420

task_log_name() {
  local name="$1"
  name="${name#:}"
  name="${name//:/_}"
  name="${name//\//_}"
  printf '%s.log' "$name"
}

print_report_hints() {
  local task="$1"
  local report_dir=""
  local results_dir=""

  case "${task}" in
    ":test")
      report_dir="${ROOT_DIR}/build/reports/tests/test"
      results_dir="${ROOT_DIR}/build/test-results/test"
      ;;
    ":integrationTest")
      report_dir="${ROOT_DIR}/build/reports/tests/integrationTest"
      results_dir="${ROOT_DIR}/build/test-results/integrationTest"
      ;;
    ":zlink-ext-netty:test")
      report_dir="${ROOT_DIR}/codec/zlink-ext-netty/build/reports/tests/test"
      results_dir="${ROOT_DIR}/codec/zlink-ext-netty/build/test-results/test"
      ;;
    ":kotlin-contract-test:test")
      report_dir="${ROOT_DIR}/kotlin-contract-test/build/reports/tests/test"
      results_dir="${ROOT_DIR}/kotlin-contract-test/build/test-results/test"
      ;;
    "samples/run_samples.sh")
      report_dir="${ROOT_DIR}/samples/build/reports"
      results_dir="${ROOT_DIR}/samples/build/test-results"
      ;;
  esac

  if [[ -n "${report_dir}" ]]; then
    printf '[REPORT] %s\n' "${report_dir}"
  fi
  if [[ -n "${results_dir}" ]]; then
    printf '[JUNIT] %s\n' "${results_dir}"
  fi
}

run_task() (
  set -o pipefail
  local task="$1"
  local log_file="$2"
  local gradle_args=()
  if [[ "$task" == :comparison-* ]]; then
    gradle_args=(-p perf)
  fi
  mkdir -p "$(dirname "${log_file}")"
  if command -v timeout >/dev/null 2>&1; then
    timeout "${timeout_seconds}s" ./gradlew "${gradle_args[@]}" "${task}" --no-daemon 2>&1 | tee "${log_file}"
    return $?
  fi
  ./gradlew "${gradle_args[@]}" "${task}" --no-daemon 2>&1 | tee "${log_file}"
)

for task in "${TASKS[@]}"; do
  log_file="${LOG_DIR}/$(task_log_name "${task}")"
  printf '[RUN] %s\n' "$task"
  if ! run_task "$task" "${log_file}"; then
    printf '[FAIL] %s\n' "$task"
    printf '[LOG] %s\n' "${log_file}"
    print_report_hints "${task}"
    failures=$((failures + 1))
  else
    printf '[PASS] %s\n' "$task"
    printf '[LOG] %s\n' "${log_file}"
  fi
done

sample_log="${LOG_DIR}/samples_run_samples.sh.log"
printf '[RUN] samples/run_samples.sh\n'
mkdir -p "$(dirname "${sample_log}")"
if ! "${ROOT_DIR}/samples/run_samples.sh" 2>&1 | tee "${sample_log}"; then
  printf '[FAIL] samples/run_samples.sh\n'
  printf '[LOG] %s\n' "${sample_log}"
  print_report_hints "samples/run_samples.sh"
  failures=$((failures + 1))
else
  printf '[PASS] samples/run_samples.sh\n'
  printf '[LOG] %s\n' "${sample_log}"
fi

# Perf runner option parsing and reports (no measurement).
for perf_test in "${ROOT_DIR}"/perf/{multi,single}/tests/*.sh; do
  printf '[RUN] %s\n' "${perf_test#"${ROOT_DIR}/"}"
  if bash "${perf_test}"; then
    printf '[PASS] %s\n' "${perf_test#"${ROOT_DIR}/"}"
  else
    printf '[FAIL] %s\n' "${perf_test#"${ROOT_DIR}/"}"
    failures=$((failures + 1))
  fi
done

if (( failures > 0 )); then
  printf 'Test summary: %d failed\n' "$failures"
  exit 1
fi

printf 'Test summary: all tasks and sample smoke passed\n'
