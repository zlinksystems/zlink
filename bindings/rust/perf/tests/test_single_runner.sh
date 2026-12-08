#!/usr/bin/env bash
set -euo pipefail

PERF_DIR="$(cd "$(dirname "$0")/.." && pwd)"
RUNNER="$PERF_DIR/run_benchmarks.sh"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT
mkdir -p "$WORK/build/release" "$WORK/bin"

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
    echo "RESULT,current,$pattern,$transport,$size,$metric,1"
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

PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES=1 bash "$RUNNER" "${common[@]}" \
    --transports tcp --send-hwm 9 --recv-hwm 8 --output "$WORK/diagnostic.txt" \
    > "$WORK/runner.log" 2>&1
grep -Fxq -- '- diagnostic: manual socket overrides allowed' "$WORK/diagnostic.txt"
for role in sender receiver; do
    for run in 1 2; do
        grep -Fxq "| PAIR | tcp | 64 | $run | $role | 9 | 8 | 1024 |" "$WORK/diagnostic.txt"
    done
done

rc=0
TEST_STALL_RECEIVE=1 PERF_SINGLE_TIMEOUT_SECONDS=0.1 bash "$RUNNER" "${common[@]}" \
    --transports tcp --output "$WORK/timeout.txt" > "$WORK/runner.log" 2>&1 || rc=$?
[[ "$rc" == 1 ]]
grep -Fxq -- '- PAIR current tcp 64B: timeout' "$WORK/timeout.txt"
for role in sender receiver; do
    grep -Fxq "| PAIR | tcp | 64 | 1 | $role | 0 | 0 | 1024 |" "$WORK/timeout.txt"
done
