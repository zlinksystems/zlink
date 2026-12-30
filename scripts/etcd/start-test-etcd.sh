#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail
image="$(node -p "require('./scripts/etcd/etcd-version.json').image")"
# The limits are those of the Location server.
container=$(docker create -p 127.0.0.1::2379 "${image}" etcd \
  --data-dir=/tmp/etcd-data \
  --listen-client-urls=http://0.0.0.0:2379 \
  --advertise-client-urls=http://127.0.0.1:2379 \
  --max-txn-ops=4096 \
  --max-request-bytes=16777216)
echo "ZLINK_TEST_ETCD_CONTAINER=$container" >> "$GITHUB_ENV"
docker start "$container" >/dev/null
endpoint="http://127.0.0.1:$(docker port "$container" 2379/tcp | head -1 | sed 's/.*://')"
for _ in $(seq 1 60); do
  curl -fsS "${endpoint}/health" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -fsS "${endpoint}/health"

namespace="zlink-ci"
log="${RUNNER_TEMP}/zlink-test-etcd-clock.log"
nohup node ".github/actions/test-etcd/clock.mjs" "${endpoint}" "${namespace}" >"${log}" 2>&1 &
echo "ZLINK_TEST_ETCD_CLOCK_PID=$!" >> "${GITHUB_ENV}"
for _ in $(seq 1 50); do
  if grep -q '^READY$' "${log}"; then
    echo "ZLINK_ETCD_ENDPOINTS=${endpoint}" >> "${GITHUB_ENV}"
    echo "ZLINK_ETCD_NAMESPACE=${namespace}" >> "${GITHUB_ENV}"
    exit 0
  fi
  sleep 0.2
done
cat "${log}" >&2
echo "The Store clock of $container did not start within 10 seconds" >&2
exit 1
