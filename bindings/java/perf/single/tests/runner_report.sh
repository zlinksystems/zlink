#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

test_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_dir="$(cd "${test_dir}/../../../../.." && pwd)"
runner="${test_dir}/../run_benchmarks.sh"
scratch="$(mktemp -d)"
trap 'rm -rf "${scratch}"' EXIT

# Use a fake installDist launcher and Core prefix so the test needs no build.
prefix="${scratch}/core"
launcher="${scratch}/build/perf-single/install/zlink-java-perf-single/bin/zlink-java-perf-single"
mkdir -p "${prefix}/share/zlink" "${prefix}/lib" "${prefix}/bin" "${launcher%/*}" \
  "${scratch}/jdk/bin" "${scratch}/bin"
core_version="$(awk -F= '/^LIBZLINK_VERSION=/{print $2}' "${repo_dir}/VERSION")"
printf '{\n  "version": "%s"\n}\n' "${core_version}" > "${prefix}/share/zlink/core-package-provenance.json"
touch "${prefix}/lib/libzlink.so" "${prefix}/lib/libzlink.dylib" "${prefix}/bin/zlink.dll"
cat > "${scratch}/jdk/bin/java" <<'JAVA'
#!/usr/bin/env bash
printf 'openjdk version "25.0.0"\n' >&2
JAVA

# Record sleep arguments without introducing real delays during the test.
export PERF_TEST_PYTHON="$(command -v python3)"
export PERF_TEST_SLEEPS="${scratch}/sleeps"
cat > "${scratch}/bin/python3" <<'PYTHON'
#!/usr/bin/env bash
if [[ $# == 2 && $1 == "-" && $2 =~ ^[0-9]+$ ]]; then
  printf '%s\n' "$2" >> "${PERF_TEST_SLEEPS}"
  exit 0
fi
exec "${PERF_TEST_PYTHON}" "$@"
PYTHON

export PERF_TEST_CASES="${scratch}/cases"
cat > "${launcher}" <<'LAUNCHER'
#!/usr/bin/env bash
set -euo pipefail
pattern="$1" transport="$2" size="$3"
shift 3
batch_option="" recv_option="" send_hwm=0
while (( $# > 0 )); do
  case "$1" in
    --batch) batch_option="$2" ;;
    --rcvtimeo) recv_option="$2" ;;
    --send-hwm) send_hwm="$2" ;;
  esac
  shift 2
done
printf '%s,%s,%s,%s,%s,%s\n' "${pattern}" "${transport}" "${size}" \
  "${PERF_SINGLE_BATCH:-}" "${batch_option}" "${recv_option}" >> "${PERF_TEST_CASES}"
if [[ "${send_hwm}" != 0 && "${PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES:-0}" != 1 ]]; then
  printf 'socket overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1\n' >&2
  exit 1
fi
case "${transport}:${size}" in
  wss:65536) printf 'UNSUPPORTED,current,%s,%s,%s\n' "${pattern}" "${transport}" "${size}"; exit 0 ;;
  tcp:65536) printf 'SKIP,current,%s,%s,%s\n' "${pattern}" "${transport}" "${size}"; exit 0 ;;
esac
default_batch=1024
if [[ "${size}" == 65536 ]]; then
  default_batch=64
  if [[ "${pattern}" == *_REQREP ]]; then
    default_batch=1
  fi
fi
batch="${batch_option:-${PERF_SINGLE_BATCH:-${default_batch}}}"
for socket in binder connector; do
  printf 'SOCKET_OPTIONS,%s,%s,%s,%s,%s,%s,0\n' \
    "${pattern}" "${transport}" "${size}" "${batch}" "${socket}" "${send_hwm}" >&2
done
for metric in throughput bandwidth latency latency_p95 latency_p99; do
  printf 'RESULT,current,%s,%s,%s,%s,1\n' "${pattern}" "${transport}" "${size}" "${metric}"
done
LAUNCHER
chmod +x "${scratch}/jdk/bin/java" "${scratch}/bin/python3" "${launcher}"

export JAVA_HOME="${scratch}/jdk" PATH="${scratch}/bin:${PATH}" PYTHONDONTWRITEBYTECODE=1
export ZLINK_CORE_SOURCE=release ZLINK_CORE_RELEASE_VERSION="${core_version}" ZLINK_CORE_PACKAGE_PREFIX="${prefix}"
unset PERF_SINGLE_BATCH PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES PERF_SINGLE_RCVTIMEO_MS PERF_SINGLE_PUBSUB_RCVTIMEO_MS
export PERF_FAIL_FAST=0 PERF_TASKSET=0 PERF_TRANSPORT_TRANSITION_MS=3000

run_report() {
  local name="$1" expected_status="$2" status=0
  shift 2
  : > "${PERF_TEST_SLEEPS}"
  : > "${PERF_TEST_CASES}"
  bash "${runner}" --reuse-build --build-dir "${scratch}/build" \
    --results-dir "${scratch}/${name}" --duration 1 "$@" > "${scratch}/stdout" 2> "${scratch}/stderr" || status=$?
  if [[ "${status}" != "${expected_status}" ]]; then
    cat "${scratch}/stdout" "${scratch}/stderr" >&2
    printf 'Expected %s status %s, got %s\n' "${name}" "${expected_status}" "${status}" >&2
    exit 1
  fi
  local reports=("${scratch}/${name}/single/report/"*.txt)
  report="${reports[0]}"
  awk '/^## Socket Options$/ { capture = 1 } capture && /^$/ { exit } capture' "${report}" > "${scratch}/sockets"
}

assert_line() {
  local expected="$1" file="${2:-${report}}"
  if ! grep -Fxq -- "${expected}" "${file}"; then
    printf 'Missing line in %s\n%s\n' "${file}" "${expected}" >&2
    exit 1
  fi
}

run_report defaults 0 --pattern PAIR,DEALER_ROUTER_REQREP \
  --transports tcp,ws,inproc,wss --msg-sizes 64,65536 --runs 2
assert_line '- status: complete'
assert_line '- success: 24'
assert_line '- unsupported: 4'
assert_line '- skip: 4'
assert_line '- expected_result_lines: 120'
assert_line '- actual_result_lines: 120'
assert_line '- batch: pattern- and size-based default'
assert_line '## Socket Options' "${scratch}/sockets"
assert_line '| Pattern | Transport | Size(B) | Batch | Socket | SNDHWM | RCVHWM |' "${scratch}/sockets"
assert_line '| PAIR | inproc | 65536 | 64 | binder | 0 | 0 |' "${scratch}/sockets"
assert_line '| PAIR | inproc | 65536 | 64 | connector | 0 | 0 |' "${scratch}/sockets"
assert_line '| DEALER_ROUTER_REQREP | inproc | 65536 | 1 | binder | 0 | 0 |' "${scratch}/sockets"
assert_line '| DEALER_ROUTER_REQREP | inproc | 65536 | 1 | connector | 0 | 0 |' "${scratch}/sockets"
# The table has 24 socket rows, one pair per successful combination across both runs.
diff -u <(printf '27\n') <(awk 'END { print NR }' "${scratch}/sockets")
diff -u <(printf '3000\n30000\n3000\n3000\n30000\n3000\n') "${PERF_TEST_SLEEPS}"
diff -u "${PERF_TEST_SLEEPS}" <(sed -n 's/^    \[transport cooldown \([0-9]*\)ms\]$/\1/p' "${report}")

PERF_SINGLE_BATCH=31 PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1 \
  PERF_SINGLE_RCVTIMEO_MS=23 PERF_SINGLE_PUBSUB_RCVTIMEO_MS=37 \
  run_report env_override 0 --pattern PUBSUB --transports tcp --msg-sizes 64 --send-hwm 7
assert_line 'PUBSUB,tcp,64,31,,' "${PERF_TEST_CASES}"
assert_line '- batch: 31'
assert_line '- rcvtimeo_ms: 23'
assert_line '- pubsub_rcvtimeo_ms: 37'
assert_line '| PUBSUB | tcp | 64 | 31 | binder | 7 | 0 |' "${scratch}/sockets"

PERF_SINGLE_BATCH=31 PERF_SINGLE_PUBSUB_RCVTIMEO_MS=37 \
  run_report cli_override 0 --pattern PUBSUB --transports wss,inproc --msg-sizes 64 --batch 11 --rcvtimeo 13
assert_line 'PUBSUB,wss,64,31,11,13' "${PERF_TEST_CASES}"
assert_line '- batch: 11'
assert_line '- pubsub_rcvtimeo_ms: 13'
assert_line '| PUBSUB | wss | 64 | 11 | binder | 0 | 0 |' "${scratch}/sockets"
diff -u <(printf '30000\n') "${PERF_TEST_SLEEPS}"
assert_line '    [transport cooldown 30000ms]'

PERF_TRANSPORT_TRANSITION_MS=40000 \
  run_report large_cooldown 0 --pattern PAIR --transports wss,inproc --msg-sizes 64
diff -u <(printf '40000\n') "${PERF_TEST_SLEEPS}"
assert_line '    [transport cooldown 40000ms]'

PERF_TRANSPORT_TRANSITION_MS=0 run_report no_cooldown 0 --pattern PAIR --transports ws,inproc --msg-sizes 64
diff -u /dev/null "${PERF_TEST_SLEEPS}"
diff -u /dev/null <(sed -n '/^    \[transport cooldown /p' "${report}")

PERF_FAIL_FAST=1 run_report fail_fast 1 --pattern PAIR,DEALER_ROUTER_REQREP \
  --transports ws,inproc --msg-sizes 64,65536 --runs 2 --send-hwm 7
assert_line 'socket overrides require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1' "${scratch}/stderr"
assert_line '- status: partial'
assert_line '- fail: 1'
assert_line '- expected_result_lines: 80'
assert_line '- actual_result_lines: 0'
diff -u <(printf 'PAIR,ws,64,,,\n') "${PERF_TEST_CASES}"
diff -u /dev/null "${PERF_TEST_SLEEPS}"
