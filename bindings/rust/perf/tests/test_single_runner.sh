#!/usr/bin/env bash
set -euo pipefail

PERF_DIR="$(cd "$(dirname "$0")/.." && pwd)"
RUNNER="$PERF_DIR/run_benchmarks.sh"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
repo_dir="$(cd "$PERF_DIR/../../.." && pwd)"
mkdir -p "$WORK/build/release" "$WORK/bin" "$WORK/core-build/lib"
: > "$WORK/core-build/lib/libzlink.so"
printf 'CMAKE_HOME_DIRECTORY:INTERNAL=%s/core\nCMAKE_BUILD_TYPE:STRING=Debug\n' "$repo_dir" \
    > "$WORK/core-build/CMakeCache.txt"
export ZLINK_CORE_SOURCE=local ZLINK_RUST_NATIVE_DIR="$WORK/core-build/lib"

cat > "$WORK/build/release/perf_pair" <<'FIXTURE'
#!/usr/bin/env bash
pattern="$2"
transport="$4"
size="$6"
echo "SOCKET_OPTIONS,ignored-stdout,99,99,1024"
for role in sender receiver; do
    echo "SOCKET_OPTIONS,$role,${PERF_SINGLE_SNDHWM:-$PERF_SINGLE_HWM},${PERF_SINGLE_RCVHWM:-$PERF_SINGLE_HWM},1024" >&2
done
case "$transport" in
    ws) exit 23 ;;
    wss) echo "UNSUPPORTED,rust,$pattern,$transport"; exit 0 ;;
    tcp) if [[ "${TEST_STALL_RECEIVE:-0}" == 1 ]]; then exec /bin/sleep 5; fi ;;
esac
for metric in throughput bandwidth latency latency_p95 latency_p99; do
    value=1
    if [[ "${TEST_MISSING_RESULT:-0}" == 1 && "$metric" == throughput ]]; then
        continue
    fi
    if [[ "$metric" == throughput ]]; then
        value="${TEST_THROUGHPUT:-1}"
    fi
    echo "RESULT,current,$pattern,$transport,${TEST_RESULT_SIZE:-$size},$metric,$value"
done
FIXTURE

cat > "$WORK/bin/sleep" <<'FIXTURE'
#!/usr/bin/env bash
printf '%s\n' "$1" >> "$TEST_SLEEP_LOG"
FIXTURE
chmod +x "$WORK/build/release/perf_pair" "$WORK/bin/sleep"
export PATH="$WORK/bin:$PATH"
export TEST_SLEEP_LOG="$WORK/sleep.log"

for flag in --hwm --send-hwm --recv-hwm --buf --sndbuf --rcvbuf; do
    rc=0
    PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=0 bash "$RUNNER" "$flag" 0 \
        > "$WORK/usage.log" 2>&1 || rc=$?
    [[ "$rc" == 1 ]]
    grep -Fq 'HWM and buffer flags require PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1' \
        "$WORK/usage.log"
done

for flag in --sndtimeo --rcvtimeo; do
    rc=0
    bash "$RUNNER" "$flag" 0 > "$WORK/usage.log" 2>&1 || rc=$?
    [[ "$rc" == 1 ]]
    grep -Fq 'send and receive timeouts must be positive integers in milliseconds' "$WORK/usage.log"
done
rc=0
PERF_SINGLE_PUBSUB_RCVTIMEO_MS=0 bash "$RUNNER" > "$WORK/usage.log" 2>&1 || rc=$?
[[ "$rc" == 1 ]]
grep -Fq 'send and receive timeouts must be positive integers in milliseconds' "$WORK/usage.log"

common=(--pattern PAIR --msg-sizes 64 --duration 1 --runs 2 --reuse-build
    --build-dir "$WORK/build" --results-dir "$WORK/results")
rc=0
PERF_FAIL_FAST=0 PERF_TRANSPORT_TRANSITION_MS=0 bash "$RUNNER" "${common[@]}" \
    --transports ws,inproc --output "$WORK/report.txt" > "$WORK/runner.log" 2>&1 || rc=$?
[[ "$rc" == 1 ]]
[[ "$(cat "$TEST_SLEEP_LOG")" == "30.000" ]]
grep -Fxq '| Pattern | Transport | Size(B) | Run | Role | SNDHWM | RCVHWM | Batch |' "$WORK/report.txt"
grep -Fq 'binary_exit=23' "$WORK/report.txt"
[[ "$(grep -Fxc -- '- warmup_ms: 1000' "$WORK/report.txt")" == 2 ]]
[[ "$(grep -Fxc -- '- timeout_seconds: 30' "$WORK/report.txt")" == 2 ]]
[[ "$(grep -Fxc -- '- pubsub_rcvtimeo_ms: 200' "$WORK/report.txt")" == 2 ]]
for role in sender receiver; do
    grep -Fxq "| PAIR | ws | 64 | 1 | $role | 0 | 0 | 1024 |" "$WORK/report.txt"
    for run in 1 2; do
        grep -Fxq "| PAIR | inproc | 64 | $run | $role | 0 | 0 | 1024 |" "$WORK/report.txt"
    done
done
[[ "$(grep -cE '^\| PAIR \| (ws|inproc) \| 64 \|' "$WORK/report.txt")" == 6 ]]

: > "$TEST_SLEEP_LOG"
PERF_TRANSPORT_TRANSITION_MS=31000 bash "$RUNNER" "${common[@]}" \
    --transports wss,inproc --output "$WORK/report.txt" > "$WORK/runner.log" 2>&1
[[ "$(cat "$TEST_SLEEP_LOG")" == "31.000" ]]
for role in sender receiver; do
    grep -Fxq "| PAIR | wss | 64 | 1 | $role | 0 | 0 | 1024 |" "$WORK/report.txt"
done

PERF_SINGLE_PUBSUB_RCVTIMEO_MS=17 PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1 \
    bash "$RUNNER" "${common[@]}" --duration 4 --sndtimeo 1 --rcvtimeo 1 \
    --transports tcp --send-hwm 9 --recv-hwm 8 --output "$WORK/diagnostic.txt" \
    > "$WORK/runner.log" 2>&1
grep -Fxq -- '- diagnostic: manual socket overrides allowed' "$WORK/diagnostic.txt"
[[ "$(grep -Fxc -- '- pubsub_rcvtimeo_ms: 17' "$WORK/diagnostic.txt")" == 2 ]]
[[ "$(grep -Fxc -- '- timeout_seconds: 39' "$WORK/diagnostic.txt")" == 2 ]]
for role in sender receiver; do
    for run in 1 2; do
        grep -Fxq "| PAIR | tcp | 64 | $run | $role | 9 | 8 | 1024 |" "$WORK/diagnostic.txt"
    done
done

rc=0
TEST_STALL_RECEIVE=1 PERF_SINGLE_TIMEOUT_SECONDS=1 bash "$RUNNER" "${common[@]}" \
    --transports tcp --output "$WORK/timeout.txt" > "$WORK/runner.log" 2>&1 || rc=$?
[[ "$rc" == 1 ]]
grep -Fxq 'PAIR tcp 64B run 1 failed (rc=124)' "$WORK/runner.log"
grep -Fxq -- '- PAIR current tcp 64B: timeout' "$WORK/timeout.txt"
[[ "$(grep -Fxc -- '- timeout_seconds: 1' "$WORK/timeout.txt")" == 2 ]]
for role in sender receiver; do
    grep -Fxq "| PAIR | tcp | 64 | 1 | $role | 0 | 0 | 1024 |" "$WORK/timeout.txt"
done

PERF_CORE_RUNTIME=unknown bash "$RUNNER" "${common[@]}" --transports tcp --rcvtimeo 19 \
    --output "$WORK/workspace.txt" \
    > "$WORK/runner.log" 2>&1
grep -Fxq "META,core_runtime,$WORK/core-build/lib/libzlink.so" "$WORK/workspace.txt"
grep -Fxq 'META,build,Debug' "$WORK/workspace.txt"
[[ "$(grep -Fxc -- '- pubsub_rcvtimeo_ms: 19' "$WORK/workspace.txt")" == 2 ]]

mv "$WORK/core-build/CMakeCache.txt" "$WORK/core-build/CMakeCache.saved"
cat > "$WORK/bin/uname" <<'FIXTURE'
#!/usr/bin/env bash
echo MINGW64_NT
FIXTURE
chmod +x "$WORK/bin/uname"
rc=0
bash "$RUNNER" "${common[@]}" --transports ipc --output "$WORK/windows.txt" \
    > "$WORK/runner.log" 2>&1 || rc=$?
[[ "$rc" == 1 ]]
grep -Fxq 'SKIP,current,PAIR,ipc,windows_ipc_unsupported' "$WORK/runner.log"
grep -Fq '| 64B | SKIP | SKIP | SKIP | SKIP | SKIP |' "$WORK/windows.txt"
grep -Fxq -- '- status: partial' "$WORK/windows.txt"
grep -Fxq -- '- reason: no measured case' "$WORK/windows.txt"
grep -Fxq 'META,build,unknown' "$WORK/windows.txt"
grep -Fxq -- '- expected_result_lines: 0' "$WORK/windows.txt"
! grep -Fq '| PAIR | ipc |' "$WORK/windows.txt"
rc=0
bash "$RUNNER" "${common[@]}" --transports ipc,wss --smoke --results-dir "$WORK/smoke-results" \
    --output "$WORK/smoke-none.txt" > "$WORK/runner.log" 2>&1 || rc=$?
[[ "$rc" == 1 ]]
grep -Fxq -- '- status: partial' "$WORK/smoke-none.txt"
grep -Fxq -- '- reason: no measured case' "$WORK/smoke-none.txt"
grep -Fq '| 64B | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED | UNSUPPORTED |' "$WORK/smoke-none.txt"
rc=0
TEST_MISSING_RESULT=1 bash "$RUNNER" "${common[@]}" --transports tcp --smoke \
    > "$WORK/runner.log" 2>&1 || rc=$?
[[ "$rc" == 1 ]]
grep -Fxq -- '- PAIR current tcp 64B: missing_result_lines' "$WORK/runner.log"
grep -Fxq -- '- reason: no measured case' "$WORK/runner.log"
rc=0
TEST_THROUGHPUT=NaN bash "$RUNNER" "${common[@]}" --transports tcp --smoke \
    --output "$WORK/smoke-nan.txt" > "$WORK/runner.log" 2>&1 || rc=$?
[[ "$rc" == 1 ]]
grep -Fq "run 1: invalid throughput value 'NaN'" "$WORK/smoke-nan.txt"
[[ "$(grep -Fc 'RESULT,current,PAIR,tcp,64,' "$WORK/smoke-nan.txt" || true)" == 0 ]]
rc=0
TEST_RESULT_SIZE=128 bash "$RUNNER" "${common[@]}" --transports tcp --smoke \
    --output "$WORK/smoke-wrong-size.txt" > "$WORK/runner.log" 2>&1 || rc=$?
[[ "$rc" == 2 ]]
grep -Fq 'PAIR,tcp,128 has no case row' "$WORK/runner.log"
[[ ! -e "$WORK/smoke-wrong-size.txt" ]]
bash "$RUNNER" "${common[@]}" --transports ipc,tcp --smoke --results-dir "$WORK/smoke-results" \
    --output "$WORK/smoke-complete.txt" > "$WORK/runner.log" 2>&1
grep -Fxq -- '- status: complete' "$WORK/smoke-complete.txt"
grep -Fxq -- '- actual_result_lines: 5' "$WORK/smoke-complete.txt"
[[ ! -e "$WORK/smoke-results" ]]
rc=0
bash "$RUNNER" "${common[@]}" --transports tcp --pattern UNKNOWN --smoke \
    --output "$WORK/smoke-invalid.txt" > "$WORK/runner.log" 2>&1 || rc=$?
[[ "$rc" == 2 ]]
grep -Fq 'empty case input' "$WORK/runner.log"
[[ ! -e "$WORK/smoke-invalid.txt" ]]
