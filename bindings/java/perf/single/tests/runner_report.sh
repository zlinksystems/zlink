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

export PERF_TEST_UNAME="$(command -v uname)" PERF_TEST_TIMEOUTS="${scratch}/timeouts"
cat > "${scratch}/bin/uname" <<'UNAME'
#!/usr/bin/env bash
if [[ "${1:-}" == -s ]]; then
  case "${PERF_TEST_PLATFORM:-}" in
    windows) printf 'MINGW64_NT\n'; exit 0 ;;
    macos) printf 'Darwin\n'; exit 0 ;;
  esac
fi
exec "${PERF_TEST_UNAME}" "$@"
UNAME
cat > "${scratch}/bin/timeout" <<'TIMEOUT'
#!/usr/bin/env bash
printf '%s\n' "$1" >> "${PERF_TEST_TIMEOUTS}"
shift
exec "$@"
TIMEOUT

export PERF_TEST_CASES="${scratch}/cases"
cat > "${launcher}" <<'LAUNCHER'
#!/usr/bin/env bash
set -euo pipefail
pattern="$1" transport="$2" size="$3"
shift 3
batch_option="" recv_option="" send_hwm_option=""
while (( $# > 0 )); do
  case "$1" in
    --batch) batch_option="$2" ;;
    --rcvtimeo) recv_option="$2" ;;
    --send-hwm) send_hwm_option="$2" ;;
  esac
  shift 2
done
printf '%s,%s,%s,%s,%s,%s,%s\n' "${pattern}" "${transport}" "${size}" \
  "${PERF_SINGLE_BATCH:-}" "${batch_option}" "${recv_option}" "${send_hwm_option}" >> "${PERF_TEST_CASES}"
# Fixed Socket Options fixtures.
printf 'SOCKET_OPTIONS,sender,%s,0,17\n' "${PERF_TEST_SNDHWM:-0}" >&2
if [[ "${PERF_TEST_FAIL:-0}" == 1 ]]; then
  printf 'FAIL,current,%s,%s,%s,fixture_failure,"with detail"\n' "${pattern}" "${transport}" "${size}"
  exit 1
fi
if [[ "${transport}:${size}" == wss:65536 ]]; then
  printf 'UNSUPPORTED,current,%s,%s,%s\n' "${pattern}" "${transport}" "${size}"
  exit 0
fi
if [[ "${PERF_TEST_SKIP:-0}" == 1 ]]; then
  printf 'SKIP,current,%s,%s,%s\n' "${pattern}" "${transport}" "${size}"
  exit 0
fi
if [[ "${PERF_TEST_MISSING_RECEIVER:-0}" != 1 ]]; then
  printf 'SOCKET_OPTIONS,receiver,0,0,17\n' >&2
fi
for metric in throughput bandwidth latency latency_p95 latency_p99; do
  value=1
  if [[ "${metric}" == throughput ]]; then
    value="${PERF_TEST_THROUGHPUT:-1}"
  fi
  printf 'RESULT,current,%s,%s,%s,%s,%s\n' "${pattern}" "${transport}" "${size}" "${metric}" "${value}"
done
case "${PERF_TEST_EXTRA_RESULT:-}" in
  duplicate) printf 'RESULT,current,%s,%s,%s,throughput,2\n' "${pattern}" "${transport}" "${size}" ;;
  unknown) printf 'RESULT,current,%s,%s,%s,speed,2\n' "${pattern}" "${transport}" "${size}" ;;
  no_case) printf 'RESULT,current,%s,inproc,%s,throughput,2\n' "${pattern}" "${size}" ;;
esac
LAUNCHER
chmod +x "${scratch}/jdk/bin/java" "${scratch}/bin/"{python3,uname,timeout} "${launcher}"

export JAVA_HOME="${scratch}/jdk" PATH="${scratch}/bin:${PATH}" PYTHONDONTWRITEBYTECODE=1
export ZLINK_CORE_SOURCE=release ZLINK_CORE_RELEASE_VERSION="${core_version}" ZLINK_CORE_PACKAGE_PREFIX="${prefix}"
unset PERF_SINGLE_BATCH PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES PERF_SINGLE_RCVTIMEO_MS PERF_SINGLE_PUBSUB_RCVTIMEO_MS
unset PERF_SINGLE_SNDTIMEO_MS PERF_SINGLE_TIMEOUT_SECONDS PERF_TRANSPORTS
export PERF_FAIL_FAST=0 PERF_TASKSET=0 PERF_TRANSPORT_TRANSITION_MS=3000

run_report() {
  local name="$1" expected_status="$2" status=0
  shift 2
  : > "${PERF_TEST_SLEEPS}"
  : > "${PERF_TEST_CASES}"
  : > "${PERF_TEST_TIMEOUTS}"
  bash "${PERF_TEST_RUNNER:-${runner}}" --reuse-build --build-dir "${scratch}/build" \
    --results-dir "${scratch}/${name}" --duration 1 "$@" > "${scratch}/stdout" 2> "${scratch}/stderr" || status=$?
  if [[ "${status}" != "${expected_status}" ]]; then
    cat "${scratch}/stdout" "${scratch}/stderr" >&2
    printf 'Expected %s status %s, got %s\n' "${name}" "${expected_status}" "${status}" >&2
    exit 1
  fi
  local reports=("${scratch}/${name}/single/report/"*.txt)
  report="${reports[0]}"
  if [[ "${status}" == 2 ]]; then
    test ! -e "${report}"
    ! grep -q '^## Effective Options' "${scratch}/stdout"
    return
  fi
  awk '/^## Socket Options$/ { capture = 1 } /^## Effective Options \(result\)$/ { capture = 0 } capture' \
    "${report}" > "${scratch}/sockets"
}

assert_line() {
  local expected="$1" file="${2:-${report}}"
  if ! grep -Fxq -- "${expected}" "${file}"; then
    printf 'Missing line in %s\n%s\n' "${file}" "${expected}" >&2
    exit 1
  fi
}

run_report defaults 0 --pattern PAIR,DEALER_ROUTER_REQREP \
  --transports tcp,ws,inproc,wss --msg-sizes 64,65536 --runs 2 --output "${scratch}/report-copy"
cmp "${report}" "${scratch}/report-copy"
assert_line '- status: complete'
assert_line '- expected_result_lines: 70'
assert_line '- actual_result_lines: 70'
assert_line '- batch: §1.1.3'
assert_line '- timeout_seconds: 30'
assert_line 'META,build,unknown'
assert_line 'META,core_revision,unknown'
assert_line '## Socket Options' "${scratch}/sockets"
assert_line '| Pattern | Transport | Size(B) | Run | Role | SNDHWM | RCVHWM | Batch |' "${scratch}/sockets"
warmup_source="${test_dir}/../Zlink.BindingBench/src/main/java/systems/zlink/perf/single/PerfSingleBatch.java"
java_warmup_ms="$(sed -nE 's/^[[:space:]]*static final long SINGLE_WARMUP_MS = ([0-9_]+);$/\1/p' "${warmup_source}" | tr -d '_')"
test -n "${java_warmup_ms}"
assert_line "- warmup_ms: ${java_warmup_ms}"
timeout_source="${test_dir}/../../common/src/main/java/systems/zlink/perf/PerfArgs.java"
java_socket_timeout_ms="$(sed -nE 's/^[[:space:]]*private static final int SINGLE_DEFAULT_SOCKET_TIMEOUT_MS = ([0-9_]+);$/\1/p' "${timeout_source}" | tr -d '_')"
test -n "${java_socket_timeout_ms}"
for timeout_label in sndtimeo_ms rcvtimeo_ms pubsub_rcvtimeo_ms; do
  assert_line "- ${timeout_label}: ${java_socket_timeout_ms}"
done
diff -u <(printf '30s\n') <(sort -u "${PERF_TEST_TIMEOUTS}")
assert_line 'PAIR,inproc,65536,,,,' "${PERF_TEST_CASES}"
assert_line 'DEALER_ROUTER_REQREP,inproc,65536,,,,' "${PERF_TEST_CASES}"
assert_line '| PAIR | inproc | 65536 | 1 | sender | 0 | 0 | 17 |' "${scratch}/sockets"
assert_line '| PAIR | inproc | 65536 | 2 | receiver | 0 | 0 | 17 |' "${scratch}/sockets"
assert_line '| DEALER_ROUTER_REQREP | wss | 65536 | 2 | sender | 0 | 0 | 17 |' "${scratch}/sockets"
# Two roles over two runs for 14 successful cases, and four observed rows for unsupported runs.
diff -u <(printf '60\n') <(awk '/^\| (PAIR|DEALER_ROUTER_REQREP) / { count++ } END { print count }' "${scratch}/sockets")
# doc/perf/PERF_SINGLE_TEST_POLICY.md §7.1, PERF_TRANSPORT_TRANSITION_MS.
diff -u <(printf '3000\n30000\n3000\n3000\n30000\n3000\n') "${PERF_TEST_SLEEPS}"
diff -u "${PERF_TEST_SLEEPS}" <(sed -n 's/^    \[transport cooldown \([0-9]*\)ms\]$/\1/p' "${scratch}/stdout")

PERF_SINGLE_BATCH=31 PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1 PERF_TEST_SNDHWM=7 \
  PERF_SINGLE_RCVTIMEO_MS=23 PERF_SINGLE_PUBSUB_RCVTIMEO_MS=37 \
  run_report env_override 0 --pattern 'pair, pubsub' --transports tcp --msg-sizes 64 --send-hwm 7 --duration 3
assert_line 'PAIR,tcp,64,31,,,7' "${PERF_TEST_CASES}"
assert_line 'PUBSUB,tcp,64,31,,,7' "${PERF_TEST_CASES}"
assert_line '- batch: 31'
assert_line '- rcvtimeo_ms: 23'
assert_line '- pubsub_rcvtimeo_ms: 37'
assert_line '- sndhwm: 7'
assert_line '- timeout_seconds: 33'
diff -u <(printf '33s\n33s\n') "${PERF_TEST_TIMEOUTS}"
assert_line '- diagnostic: manual socket overrides allowed' "${scratch}/sockets"
assert_line '| PUBSUB | tcp | 64 | 1 | sender | 7 | 0 | 17 |' "${scratch}/sockets"

printf '{\n  "version": "%s",\n  "source": {\n    "revision": "abc123"\n  }\n}\n' "${core_version}" \
  > "${prefix}/share/zlink/core-package-provenance.json"
cmake_package="${prefix}/lib/cmake/zlink"
mkdir -p "${cmake_package}"
case "$(uname -s)" in
  Darwin*) runtime_path=lib/libzlink.dylib ;;
  MINGW*|MSYS*|CYGWIN*) runtime_path=bin/zlink.dll ;;
  *) runtime_path=lib/libzlink.so ;;
esac
cat > "${cmake_package}/zlinkTargets-relwithdebinfo.cmake" <<CMAKE
# Generated CMake target import file for configuration "RelWithDebInfo".
set_target_properties(zlink::libzlink PROPERTIES
  IMPORTED_LOCATION_RELWITHDEBINFO "\${_IMPORT_PREFIX}/${runtime_path}"
)
CMAKE
PERF_CORE_RUNTIME=unused-runtime PERF_SINGLE_BATCH=31 PERF_SINGLE_PUBSUB_RCVTIMEO_MS=37 PERF_SINGLE_TIMEOUT_SECONDS=4 \
  run_report cli_override 0 --pattern PUBSUB --transports wss,inproc --msg-sizes 64 --batch 11 --rcvtimeo 13
assert_line 'PUBSUB,wss,64,31,11,13,' "${PERF_TEST_CASES}"
assert_line '- batch: 11'
assert_line '- rcvtimeo_ms: 13'
assert_line '- pubsub_rcvtimeo_ms: 13'
assert_line '- timeout_seconds: 4'
assert_line "META,core_runtime,${prefix}/${runtime_path}"
assert_line 'META,core_revision,abc123'
assert_line 'META,build,RelWithDebInfo'
diff -u <(printf '4s\n4s\n') "${PERF_TEST_TIMEOUTS}"
diff -u <(printf '30000\n') "${PERF_TEST_SLEEPS}"
assert_line '    [transport cooldown 30000ms]' "${scratch}/stdout"

workspace="${scratch}/workspace"
mkdir -p "${workspace}/bindings/java/perf/single" "${workspace}/bindings/tools" \
  "${workspace}/bindings/java/gradle" "${workspace}/bindings/python/perf" "${workspace}/core/build/lib" \
  "${workspace}/core/build/windows-x64/install/bin" "${workspace}/core/include" "${workspace}/core/src"
cp "${runner}" "${workspace}/bindings/java/perf/single/"
cp "${repo_dir}/bindings/java/perf/require_java25.sh" "${workspace}/bindings/java/perf/"
cp "${repo_dir}/bindings/java/gradle/libs.versions.toml" "${workspace}/bindings/java/gradle/"
cp "${repo_dir}/bindings/tools/local_core_runtime.sh" "${workspace}/bindings/tools/"
cp "${repo_dir}/bindings/python/perf/perf_report.py" "${workspace}/bindings/python/perf/"
cp "${repo_dir}/bindings/python/perf/perf_metrics.py" "${workspace}/bindings/python/perf/"
cp "${repo_dir}/VERSION" "${workspace}/"
case "${runtime_path}" in
  bin/*) core_build="${workspace}/core/build/windows-x64"; workspace_runtime="${core_build}/install/${runtime_path}" ;;
  *) core_build="${workspace}/core/build"; workspace_runtime="${core_build}/${runtime_path}" ;;
esac
touch "${workspace_runtime}"
printf '%s\n' 'CMAKE_BUILD_TYPE:STRING=Debug' > "${core_build}/CMakeCache.txt"
git init -q "${workspace}"
printf '/core/build/\n' >> "${workspace}/.git/info/exclude"
export PERF_TEST_REAL_GIT="$(command -v git)" PERF_TEST_WORKSPACE="${workspace}"
export PERF_TEST_CORE_REVISION=1234567890abcdef1234567890abcdef12345678
cat > "${scratch}/bin/git" <<'GIT'
#!/usr/bin/env bash
if [[ "${*}" == "--no-optional-locks -C ${PERF_TEST_WORKSPACE} rev-parse HEAD" ]]; then
  printf '%s\n' "${PERF_TEST_CORE_REVISION}"
  exit 0
fi
exec "${PERF_TEST_REAL_GIT}" "$@"
GIT
chmod +x "${scratch}/bin/git"
# Changes outside core do not mark the selected Core revision dirty.
touch "${workspace}/outside-core.txt"
ZLINK_CORE_SOURCE=local PERF_TEST_RUNNER="${workspace}/bindings/java/perf/single/run_benchmarks.sh" \
  run_report workspace_core 0 --pattern PAIR --transports tcp --msg-sizes 64
assert_line 'META,core_source,local'
assert_line "META,core_runtime,${workspace_runtime}"
assert_line "META,core_revision,${PERF_TEST_CORE_REVISION}"
assert_line 'META,build,Debug'
printf '%s\n' 'CMAKE_BUILD_TYPE:STRING=' > "${core_build}/CMakeCache.txt"
touch -t 200001010000 "${workspace}/core/src/example.cpp"
ZLINK_CORE_SOURCE=local PERF_TEST_RUNNER="${workspace}/bindings/java/perf/single/run_benchmarks.sh" \
  run_report dirty_workspace_core 0 --pattern PAIR --transports tcp --msg-sizes 64
assert_line "META,core_revision,${PERF_TEST_CORE_REVISION}-dirty"
assert_line 'META,build,unknown'

PERF_TRANSPORT_TRANSITION_MS=40000 \
  run_report large_cooldown 0 --pattern PAIR --transports wss,inproc --msg-sizes 64
diff -u <(printf '40000\n') "${PERF_TEST_SLEEPS}"
assert_line '    [transport cooldown 40000ms]' "${scratch}/stdout"

PERF_TRANSPORT_TRANSITION_MS=0 \
  run_report minimum_cooldown 0 --pattern PAIR --transports ws,inproc --msg-sizes 64
diff -u <(printf '30000\n') "${PERF_TEST_SLEEPS}"

PERF_TRANSPORT_TRANSITION_MS=0 \
  run_report no_cooldown 0 --pattern PAIR --transports tcp,inproc --msg-sizes 64
diff -u /dev/null "${PERF_TEST_SLEEPS}"

PERF_TEST_FAIL=1 PERF_FAIL_FAST=1 run_report fail_fast 1 --pattern PAIR,DEALER_ROUTER_REQREP \
  --transports ws,inproc --msg-sizes 64,65536 --runs 2
assert_line 'Failed PAIR ws 64B (run 1, exit 1) fixture_failure,"with detail"' "${scratch}/stderr"
assert_line '- PAIR current ws 64B: fixture_failure,"with detail"'
assert_line '- PAIR current inproc 65536B: fail_fast'
assert_line '- status: partial'
assert_line '- expected_result_lines: 40'
assert_line '- actual_result_lines: 0'
assert_line '| PAIR | ws | 64 | 1 | sender | 0 | 0 | 17 |' "${scratch}/sockets"
diff -u <(printf 'PAIR,ws,64,,,,\n') "${PERF_TEST_CASES}"
diff -u /dev/null "${PERF_TEST_SLEEPS}"

PERF_TEST_SKIP=1 run_report skipped 1 --pattern PAIR --transports tcp --msg-sizes 64
assert_line '      | 64B | SKIP | SKIP | SKIP | SKIP | SKIP |'
assert_line '- expected_result_lines: 0'
assert_line '- status: partial'
assert_line '- reason: no measured case'

PERF_TEST_PLATFORM=windows run_report windows_ipc 1 --pattern PAIR --transports ipc --msg-sizes 64
assert_line '      SKIP PAIR ipc 64B (Windows IPC)' "${scratch}/stdout"
assert_line '      | 64B | SKIP | SKIP | SKIP | SKIP | SKIP |'
assert_line '- expected_result_lines: 0'
assert_line '- status: partial'
assert_line '- reason: no measured case'
diff -u /dev/null "${PERF_TEST_CASES}"

PERF_TEST_PLATFORM=windows PERF_TRANSPORT_TRANSITION_MS=0 \
  run_report windows_tcp_and_ipc 0 --pattern PAIR --transports tcp,ipc --msg-sizes 64
assert_line '      | 64B | SKIP | SKIP | SKIP | SKIP | SKIP |'
assert_line '- actual_result_lines: 5'

PERF_TEST_PLATFORM=windows run_report windows_defaults 0 --pattern PAIR --msg-sizes 64
diff -u <(printf '%s\n' tcp tls ws wss inproc) <(cut -d, -f2 "${PERF_TEST_CASES}")
assert_line '- actual_result_lines: 25'

PERF_TEST_PLATFORM=macos run_report macos_defaults 0 --pattern PAIR --msg-sizes 64
diff -u <(printf '%s\n' tcp tls ws wss inproc ipc) <(cut -d, -f2 "${PERF_TEST_CASES}")
assert_line '| PAIR | ipc | 64 | 1 | receiver | 0 | 0 | 17 |' "${scratch}/sockets"
assert_line '- actual_result_lines: 30'

PERF_TEST_THROUGHPUT=NaN run_report invalid_metric 1 --pattern PAIR --transports tcp --msg-sizes 64
assert_line "- PAIR current tcp 64B: run 1: invalid throughput value 'NaN'"
assert_line '- actual_result_lines: 0'

PERF_TEST_EXTRA_RESULT=duplicate run_report duplicate_metric 2 --pattern PAIR --transports tcp --msg-sizes 64
grep -Fq 'duplicate throughput for run 1' "${scratch}/stderr"

PERF_TEST_EXTRA_RESULT=unknown run_report unknown_metric 2 --pattern PAIR --transports tcp --msg-sizes 64
grep -Fq 'unknown metric speed' "${scratch}/stderr"

PERF_TEST_EXTRA_RESULT=no_case run_report metric_without_case 2 --pattern PAIR --transports tcp --msg-sizes 64
grep -Fq 'PAIR,inproc,64 has no case row' "${scratch}/stderr"

run_report unsupported_only 1 --pattern PAIR --transports wss --msg-sizes 65536
assert_line '- status: partial'
assert_line '- reason: no measured case'
assert_line '- actual_result_lines: 0'

PERF_TEST_MISSING_RECEIVER=1 run_report missing_role 1 --pattern PAIR --transports tcp --msg-sizes 64
assert_line '- PAIR current tcp 64B: missing SOCKET_OPTIONS for run 1, receiver'
assert_line '- status: partial'
assert_line '- actual_result_lines: 0'

PERF_TEST_SNDHWM=7 run_report invalid_hwm 1 --pattern PAIR --transports wss --msg-sizes 65536
assert_line '- PAIR current wss 65536B: run 1, sender: nonzero HWM (SNDHWM=7, RCVHWM=0); missing_result_lines'
assert_line '- status: partial'

PERF_TEST_SNDHWM=invalid run_report malformed_hwm 2 --pattern PAIR --transports tcp --msg-sizes 64
grep -Fq 'SNDHWM and RCVHWM must be integers' "${scratch}/stderr"

for timeout_option in --sndtimeo --rcvtimeo; do
  status=0
  bash "${runner}" --reuse-build --build-dir "${scratch}/build" --results-dir "${scratch}/invalid_timeout" \
    --pattern PAIR --transports tcp --msg-sizes 64 "${timeout_option}" 0 \
    > "${scratch}/stdout" 2> "${scratch}/stderr" || status=$?
  test "${status}" = 1
  grep -Fq 'must be >= 1' "${scratch}/stderr"
done
