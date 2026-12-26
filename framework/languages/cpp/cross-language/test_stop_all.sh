#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN_DIR="$(mktemp -d)"
trap 'rm -rf "${RUN_DIR}"' EXIT

# Load the cleanup owner without launching smoke roles.
# shellcheck disable=SC1090
source <(sed -n '/^PIDS=()/,/^cleanup() {/p' \
  "${SCRIPT_DIR}/run_cross_language_smoke.sh" | sed '$d')

kill() { printf 'kill %s\n' "$*" >>"${RUN_DIR}/actual"; }
wait() { printf 'wait %s\n' "$*" >>"${RUN_DIR}/actual"; }
docker() { printf 'docker %s\n' "$*" >>"${RUN_DIR}/actual"; }

PIDS=(role-a role-b)
ETCD_CLOCK_PIDS=(clock-a clock-b)
ETCD_CONTAINERS=(etcd-container)
REDIS_PIDS=(store-a store-b)
REDIS_CONTAINERS=(store-container)
stop_all
cat >"${RUN_DIR}/expected" <<'EXPECTED'
kill role-a
kill role-b
wait role-a
wait role-b
kill clock-a
kill clock-b
wait clock-a
wait clock-b
docker rm -f etcd-container
docker rm -f store-container
kill store-a
kill store-b
wait store-a
wait store-b
EXPECTED
diff -u "${RUN_DIR}/expected" "${RUN_DIR}/actual"
[[ ${#PIDS[@]} == 0 && ${#ETCD_CLOCK_PIDS[@]} == 0 && ${#ETCD_CONTAINERS[@]} == 0 \
  && ${#REDIS_PIDS[@]} == 0 && ${#REDIS_CONTAINERS[@]} == 0 ]]

# Repeated cleanup must not signal empty or already reaped PID entries.
stop_all
diff -u "${RUN_DIR}/expected" "${RUN_DIR}/actual"

# keep-etcd must stop hosts (and redis) while leaving etcd clock and container intact.
: >"${RUN_DIR}/actual"
PIDS=(role-c)
ETCD_CLOCK_PIDS=(clock-c)
ETCD_CONTAINERS=(etcd-c)
REDIS_PIDS=(store-c)
REDIS_CONTAINERS=(redis-c)
stop_all keep-etcd
cat >"${RUN_DIR}/expected-keep-etcd" <<'EXPECTED'
kill role-c
wait role-c
docker rm -f redis-c
kill store-c
wait store-c
EXPECTED
diff -u "${RUN_DIR}/expected-keep-etcd" "${RUN_DIR}/actual"
[[ ${#PIDS[@]} == 0 && ${#ETCD_CLOCK_PIDS[@]} == 1 && ${#ETCD_CONTAINERS[@]} == 1 \
  && ${#REDIS_PIDS[@]} == 0 && ${#REDIS_CONTAINERS[@]} == 0 ]]

# keep-redis must stop hosts and etcd while leaving redis intact.
: >"${RUN_DIR}/actual"
PIDS=(role-d)
REDIS_PIDS=(store-d)
REDIS_CONTAINERS=(redis-d)
stop_all keep-redis
cat >"${RUN_DIR}/expected-keep-redis" <<'EXPECTED'
kill role-d
wait role-d
kill clock-c
wait clock-c
docker rm -f etcd-c
EXPECTED
diff -u "${RUN_DIR}/expected-keep-redis" "${RUN_DIR}/actual"
[[ ${#PIDS[@]} == 0 && ${#ETCD_CLOCK_PIDS[@]} == 0 && ${#ETCD_CONTAINERS[@]} == 0 \
  && ${#REDIS_PIDS[@]} == 1 && ${#REDIS_CONTAINERS[@]} == 1 ]]

echo 'stop_all ordering, keep flags, and repeated cleanup: passed'
