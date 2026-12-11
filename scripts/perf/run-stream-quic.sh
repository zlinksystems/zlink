#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

if (( $# < 4 )); then
    echo "usage: $0 ws1|ws2|local-server|local-client BINARY LOG_PREFIX SCENARIO [bench options]" >&2
    exit 2
fi
slot=$1
binary=$(realpath "$2")
prefix=$3
shift 3
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
case "$slot" in
    ws1)
        # Keep the repository's perf lock for the entire server and PID sampler run.
        exec "$script_dir/with-perf-lock.sh" -- "$0" locked-ws1 "$binary" "$prefix" "$@"
        ;;
    locked-ws1) role=server; cpus=${ZLINK_BENCH_CPUS:-16-23};;
    ws2) role=client; cpus=${ZLINK_BENCH_CPUS:-0-7};;
    local-server) role=server; cpus=${ZLINK_BENCH_CPUS:-$(taskset -pc "$$" | awk '{print $NF}')};;
    local-client) role=client; cpus=${ZLINK_BENCH_CPUS:-$(taskset -pc "$$" | awk '{print $NF}')};;
    *) echo "unknown host role: $slot" >&2; exit 2;;
esac

if [[ $slot != local-* ]]; then
    command -v pidstat >/dev/null
fi
umask 077
mkdir -p -- "$(dirname -- "$prefix")"
ulimit -n 65536
{
    git -C "$script_dir/../.." rev-parse HEAD
    sha256sum "$binary"
    printf 'affinity=%s fd_limit=%s\n' "$cpus" "$(ulimit -n)"
    printf 'command='
    printf ' %q' "$binary" "$role" "$@"
    printf '\n'
} > "$prefix.meta"

bench_pid=
sampler_pid=
cleanup() {
    if [[ -n $sampler_pid ]]; then
        kill "$sampler_pid" 2>/dev/null || true
        wait "$sampler_pid" 2>/dev/null || true
    fi
    if [[ -n $bench_pid ]]; then
        kill "$bench_pid" 2>/dev/null || true
        wait "$bench_pid" 2>/dev/null || true
    fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
taskset -c "$cpus" "$binary" "$role" "$@" > "$prefix.csv" 2> "$prefix.stderr" &
bench_pid=$!
if command -v pidstat >/dev/null; then
    LC_ALL=C stdbuf -oL pidstat -t -r -u -p "$bench_pid" 1 > "$prefix.pidstat" 2>&1 &
    sampler_pid=$!
else
    printf 'pidstat unavailable on local host; see process samples in CSV.\n' > "$prefix.pidstat"
fi
result=0
wait "$bench_pid" || result=$?
bench_pid=
printf 'exit_status=%s\n' "$result" >> "$prefix.meta"
exit "$result"
