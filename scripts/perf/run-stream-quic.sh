#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

if (( $# < 4 )); then
    echo "usage: $0 server|client|local-server|local-client BINARY LOG_PREFIX SCENARIO [bench options]" >&2
    exit 2
fi
slot=$1
binary=$(realpath "$2")
prefix=$3
shift 3
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
case "$slot" in
    server) role=server; cpus=${ZLINK_BENCH_CPUS:-16-23};;
    client) role=client; cpus=${ZLINK_BENCH_CPUS:-8-31};;
    local-server|local-client)
        role=${slot#local-}
        cpus=${ZLINK_BENCH_CPUS:-$(taskset -pc "$$" | awk '{print $NF}')}
        ;;
    *) echo "unknown host role: $slot" >&2; exit 2;;
esac

run_bench() {
    set -euo pipefail
    local slot=$1 role=$2 cpus=$3 binary=$4 prefix=$5 repo=$6
    shift 6
    if [[ $slot != local-* ]]; then
        command -v pidstat >/dev/null
    fi
    umask 077
    mkdir -p -- "$(dirname -- "$prefix")"
    ulimit -n 65536
    local head_sha status
    head_sha=$(git -C "$repo" rev-parse HEAD)
    status=$(git -C "$repo" status --porcelain)
    {
        printf '%s\n' "$head_sha"
        if [[ -n $status ]]; then
            printf 'dirty=1\n'
        else
            printf 'dirty=0\n'
        fi
        printf 'git_status_porcelain_begin\n%s\ngit_status_porcelain_end\n' "$status"
        "$binary" --build-info
        sha256sum "$binary"
        printf 'affinity=%s fd_limit=%s\n' "$cpus" "$(ulimit -n)"
        printf 'command='
        printf ' %q' "$binary" "$role" "$@"
        printf '\n'
    } > "$prefix.meta"

    bench_pid=
    sampler_pid=
    local result=0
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
    printf '%s\n' "$head_sha" > "$prefix.stderr"
    printf '%s\n' "$head_sha" > "$prefix.pidstat"
    taskset -c "$cpus" "$binary" "$role" "$@" > "$prefix.csv" 2>> "$prefix.stderr" &
    bench_pid=$!
    if command -v pidstat >/dev/null; then
        LC_ALL=C stdbuf -oL pidstat -t -r -u -p "$bench_pid" 1 >> "$prefix.pidstat" 2>&1 &
        sampler_pid=$!
    else
        printf 'pidstat unavailable on local host; see process samples in CSV.\n' >> "$prefix.pidstat"
    fi
    wait "$bench_pid" || result=$?
    bench_pid=
    printf 'exit_status=%s\n' "$result" >> "$prefix.meta"
    exit "$result"
}

args=("$slot" "$role" "$cpus" "$binary" "$prefix" "$script_dir/../.." "$@")
if [[ $role == server ]]; then
    export -f run_bench
    exec "$script_dir/with-perf-lock.sh" -- bash -c 'run_bench "$@"' stream-quic "${args[@]}"
fi
run_bench "${args[@]}"
