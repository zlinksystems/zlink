#!/usr/bin/env bash
# SPDX-License-Identifier: MPL-2.0
set -euo pipefail

root=$(git rev-parse --show-toplevel)
source "$root/scripts/location-server/ready.sh"
platform=${1:?platform required}
dist=${2:?artifact directory required}
tmp=$(mktemp -d)
container=
volume=
cleanup() {
  if [[ -n $container ]]; then
    docker rm -f "$container" >/dev/null
  fi
  if [[ -n $volume ]]; then docker volume rm "$volume" >/dev/null; fi
  rm -rf "$tmp"
}
trap cleanup EXIT

printf '{"data":"/data/store","listen":"127.0.0.1:0"}\n' > "$tmp/config.json"
chmod 644 "$tmp/config.json"
mkdir "$dist/data"
docker build --platform "$platform" -t zlink-location-smoke \
  -f "$root/scripts/location-server/Dockerfile" "$dist"
rmdir "$dist/data"
volume=$(docker volume create)

refresh_log() {
  docker logs "$container" > "$tmp/server.log" 2> "$tmp/server.stderr" &&
    [[ $(docker inspect -f '{{.State.Running}}' "$container") == true ]]
}

start() {
  container=$(docker run -d --network host \
    -v "$volume:/data" \
    -v "$tmp/config.json:/config.json:ro" zlink-location-smoke --config /config.json)
  test "$(docker inspect -f '{{.Config.User}}' "$container")" = '65532:65532'
  refresh_log
  if ! endpoint=$(wait_for_location "$tmp/server.log" refresh_log); then
    cat "$tmp/server.stderr" >&2
    exit 1
  fi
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
stop
start
go run "$root/scripts/location-server/image-check.go" "$endpoint" read
stop
