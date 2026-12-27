#!/usr/bin/env bash
set -euo pipefail

action="${1:-}"
run_dir=".run"

find_port() {
  python3 - "$1" "$2" <<'PY'
import socket
import sys

for port in range(int(sys.argv[1]), int(sys.argv[2]) + 1):
    with socket.socket() as candidate:
        try:
            candidate.bind(("127.0.0.1", port))
        except OSError:
            continue
        print(port)
        raise SystemExit(0)
raise SystemExit("no free port in requested range")
PY
}

cleanup_startup() {
  current_server_pid="${server_pid:-}"
  if [[ "$current_server_pid" =~ ^[1-9][0-9]*$ ]]; then
    kill "$current_server_pid" 2>/dev/null || true
  fi
  current_location_container="${location_container:-}"
  if [[ "$current_location_container" =~ ^[0-9a-f]+$ ]]; then
    timeout 15s docker rm -fv "$current_location_container" >/dev/null 2>&1 || true
  elif [[ -n "${location_name:-}" ]]; then
    timeout 15s docker rm -fv "$location_name" >/dev/null 2>&1 || true
  fi
  if [[ "${wrote_pid_file:-0}" == 1 ]]; then
    rm -f "$run_dir/server.pid" || true
  fi
  if [[ "${wrote_container_file:-0}" == 1 ]]; then
    rm -f "$run_dir/location.container" || true
  fi
}

stop_run() {
  file_server_pid="$(cat "$run_dir/server.pid" 2>/dev/null || true)"
  if [[ "$file_server_pid" =~ ^[1-9][0-9]*$ ]]; then
    kill "$file_server_pid" 2>/dev/null || true
  fi
  file_location_container="$(cat "$run_dir/location.container" 2>/dev/null || true)"
  if [[ "$file_location_container" =~ ^[0-9a-f]+$ ]]; then
    timeout 15s docker rm -fv "$file_location_container" >/dev/null 2>&1 || true
  fi
  rm -f "$run_dir/server.pid" "$run_dir/location.container" || true
}

case "$action" in
  install)
    dotnet restore EngineLobby.sln
    ;;
  build)
    dotnet build EngineLobby.sln -c Release
    ;;
  run)
    mkdir -p "$run_dir"
    if [[ -f "$run_dir/server.pid" ]]; then
      existing_server_pid="$(cat "$run_dir/server.pid" 2>/dev/null || true)"
      if [[ "$existing_server_pid" =~ ^[1-9][0-9]*$ ]] && kill -0 "$existing_server_pid" 2>/dev/null; then
        echo "Engine Lobby is already running" >&2
        exit 1
      fi
    fi

    location_port="$(find_port 22000 22099)"
    mesh_port="$(find_port 22100 22699)"
    stream_port="$(find_port 22700 23299)"
    http_port="$(find_port 23300 23999)"
    location_name="zlink-location-engine-lobby-$$-$RANDOM"
    location_image="$(<location-server-image.txt)"
    location_namespace="engine-lobby-$(date +%s)-$$"

    server_pid=""
    location_container=""
    wrote_container_file=0
    wrote_pid_file=0
    trap cleanup_startup EXIT
    if ! timeout -k 2s 5s docker image inspect "$location_image" >/dev/null 2>&1; then
      timeout -k 2s 300s docker pull --quiet "$location_image" >/dev/null
    fi
    location_container="$(
      timeout 15s docker create --name "$location_name" \
        -p "127.0.0.1:${location_port}:2379" "$location_image"
    )"
    printf '%s\n' "$location_container" > "$run_dir/location.container"
    wrote_container_file=1
    printf '{"data":"/data/store","namespace":"%s","listen":"0.0.0.0:2379","allowPlaintext":true}\n' \
      "$location_namespace" > "$run_dir/location.json"
    timeout 15s docker cp "$run_dir/location.json" \
      "$location_container:/etc/zlink-location/location.json" >/dev/null
    timeout 15s docker start "$location_container" >/dev/null

    published="$(timeout 15s docker inspect \
      -f '{{(index (index .NetworkSettings.Ports "2379/tcp") 0).HostPort}}' "$location_container")"
    if [[ "$published" != "$location_port" ]]; then
      echo "Location server published port mismatch: expected $location_port, got $published" >&2
      exit 1
    fi

    for _ in $(seq 1 60); do
      if timeout 5s docker logs "$location_container" 2>&1 \
        | grep -Eq '^\{"version":"[^"]*","listen":"[^"]*"\}$'; then
        break
      fi
      sleep 1
    done
    if ! timeout 5s docker logs "$location_container" 2>&1 \
      | grep -Eq '^\{"version":"[^"]*","listen":"[^"]*"\}$'; then
      echo "Location server did not become ready" >&2
      exit 1
    fi

    cat > "$run_dir/settings.json" <<JSON
{
  "LocationEndpoint": "http://127.0.0.1:${location_port}",
  "LocationNamespace": "${location_namespace}",
  "MeshEndpoint": "tcp://127.0.0.1:${mesh_port}",
  "StreamEndpoint": "ws://127.0.0.1:${stream_port}",
  "HttpEndpoint": "http://127.0.0.1:${http_port}"
}
JSON
    printf '%s\n' "$stream_port" > "$run_dir/stream.port"
    printf '%s\n' "$http_port" > "$run_dir/http.port"

    dotnet run --project Server/EngineLobby.Server.csproj -c Release --no-build -- \
      server "$PWD/$run_dir/settings.json" > "$run_dir/server.log" 2> "$run_dir/server.err.log" &
    server_pid="$!"
    printf '%s\n' "$server_pid" > "$run_dir/server.pid"
    wrote_pid_file=1

    ready=0
    for _ in $(seq 1 60); do
      if curl -sf "http://127.0.0.1:${http_port}/ready" >/dev/null; then
        ready=1
        break
      fi
      current_server_pid="$(cat "$run_dir/server.pid" 2>/dev/null || true)"
      if [[ ! "$current_server_pid" =~ ^[1-9][0-9]*$ ]] || ! kill -0 "$current_server_pid" 2>/dev/null; then
        break
      fi
      sleep 1
    done
    if [[ "$ready" != 1 ]]; then
      echo "Engine Lobby did not become ready; see $run_dir/server.err.log" >&2
      exit 1
    fi
    trap - EXIT
    echo "engine-lobby-server=ready"
    ;;
  verify)
    http_port="$(cat "$run_dir/http.port")"
    stream_port="$(cat "$run_dir/stream.port")"
    curl -sf "http://127.0.0.1:${http_port}/ready" | grep -q '"ready":true'
    dotnet run --project Server/EngineLobby.Server.csproj -c Release --no-build -- \
      probe "ws://127.0.0.1:${stream_port}"
    ;;
  stop)
    stop_run
    ;;
  *)
    echo "usage: $0 install|build|run|verify|stop" >&2
    exit 2
    ;;
esac
