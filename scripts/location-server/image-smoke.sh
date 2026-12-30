#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

root=$(git rev-parse --show-toplevel)
platform=${1:?platform required}
dist=${2:?artifact directory required}
tag=zlink-location-smoke
container=
volume=
cleanup() {
  if [[ -n $container ]]; then
    docker rm -f "$container" >/dev/null || true
  fi
  if [[ -n $volume ]]; then docker volume rm "$volume" >/dev/null; fi
}
trap cleanup EXIT

bash "$root/scripts/location-server/image.sh" "$tag" "$platform" "$dist"
test "$(docker inspect -f '{{.Config.User}}' "$tag")" = '65532:65532'
volume=$(docker volume create)

start() {
  local state
  container="zlink-location-smoke-$$-$RANDOM"
  "$root/scripts/run-test-container.sh" -d --name "$container" -p 127.0.0.1::2379 -v "$volume:/data" "$tag" >/dev/null
  for ((attempt=0; attempt<300; attempt++)); do
    state=$(docker inspect -f '{{.State.Status}} {{.State.Health.Status}}' "$container")
    if [[ $state == 'running healthy' ]]; then
      endpoint=http://$(docker port "$container" 2379/tcp)
      return
    fi
    [[ $state == running* ]] || break
    sleep 0.2
  done
  echo "The container did not become healthy: $state" >&2
  docker logs "$container" >&2
  exit 1
}

stop() {
  docker stop -t 30 "$container" >/dev/null
  test "$(docker inspect -f '{{.State.ExitCode}}' "$container")" = 0
  docker rm "$container" >/dev/null
  container=
}

cd "$root/framework/location-server"
start
go run "$root/scripts/location-server/image-check.go" "$endpoint"
docker logs "$container" | grep -F "\"version\":\"${LOCATION_SERVER_VERSION:-dev}\"" >/dev/null
stop
start
go run "$root/scripts/location-server/image-check.go" "$endpoint" read
stop
