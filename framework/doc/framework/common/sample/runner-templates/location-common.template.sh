#!/usr/bin/env bash

# Copy this helper into each language sample runner area and keep the behavior
# equivalent across languages.

# Runner setting, not an environment interface (sample-e2e-configuration-policy §5): every
# docker create/cp/start/rm of a Location server container waits at most this many seconds.
readonly ZLINK_RUNNER_LOCATION_DOCKER_TIMEOUT_SECONDS=10
# A started server must announce that it is ready within this many seconds.
readonly ZLINK_RUNNER_LOCATION_READY_TIMEOUT_SECONDS=60

# The image name and version live in this one file per language, for example
# ghcr.io/zlinksystems/zlink-location:<version>. The sample and e2e runners read the same file.
# Kotlin runners read the file of Java.
ZLINK_LOCATION_IMAGE_FILE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/location-server-image.txt"

zlink_location_port_is_available() {
  python3 - "$1" <<'PY'
import socket
import sys

with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
    try:
        sock.bind(("127.0.0.1", int(sys.argv[1])))
    except OSError:
        raise SystemExit(1)
PY
}

zlink_location_is_bind_conflict() {
  local details="${1,,}"
  [[ "${details}" == *"address already in use"* ||
     "${details}" == *"port is already allocated"* ||
     "${details}" == *"failed to bind host port"* ||
     "${details}" == *"bind for"*"failed"* ]]
}

zlink_location_remove_by_id() {
  local container_id="$1"
  local docker_timeout_seconds="${ZLINK_RUNNER_LOCATION_DOCKER_TIMEOUT_SECONDS}"

  [[ "${container_id}" =~ ^[0-9a-f]{12,64}$ ]] || return 1
  timeout -k 2s "${docker_timeout_seconds}s" docker rm -fv \
    "${container_id}" >/dev/null 2>&1
}

# Finds a container whose ID is unknown by the label of this attempt. A container
# that only has the same name belongs to another run and stays.
zlink_location_remove_attempt() {
  local container_id="$1"
  local attempt="$2"

  if [[ ! "${container_id}" =~ ^[0-9a-f]{12,64}$ ]]; then
    container_id="$(timeout -k 2s 5s docker ps --all --quiet --no-trunc \
      --filter "label=zlink.runner.attempt=${attempt}" 2>/dev/null || true)"
  fi
  if [[ "${container_id}" =~ ^[0-9a-f]{12,64}$ ]]; then
    zlink_location_remove_by_id "${container_id}" || true
  fi
}

# Waits for the ready line of the current start. Call it again after a scenario
# starts a stopped container; the line of the earlier start does not count.
zlink_location_wait_ready() {
  local container_id="$1"
  local started_at logs_fd logs_pid log_status=0

  started_at="$(timeout -k 2s 5s docker inspect -f '{{.State.StartedAt}}' \
    "${container_id}")" || return 1

  # The Docker port can accept TCP before the server listens, so wait for the
  # JSON line that the server writes to stdout once it accepts requests.
  exec {logs_fd}< <(
    exec timeout -k 2s "${ZLINK_RUNNER_LOCATION_READY_TIMEOUT_SECONDS}s" \
      docker logs --follow --since "${started_at}" "${container_id}" 2>/dev/null
  ) || return 1
  logs_pid=$!
  grep -Eq '^\{"version":"[^"]*","listen":"[^"]*"\}$' <&"${logs_fd}" || log_status=$?
  exec {logs_fd}<&-
  kill "${logs_pid}" 2>/dev/null || true
  wait "${logs_pid}" 2>/dev/null || true
  if (( log_status != 0 )); then
    printf 'Location server container %s did not become ready.\n' "${container_id}" >&2
    timeout -k 2s 5s docker logs --tail 20 "${container_id}" >&2 || true
    return 1
  fi
}

zlink_location_start_scoped() {
  local scope="$1"
  local namespace="$2"
  local location_min_port="$3"
  local location_max_port="$4"
  local docker_timeout_seconds="${ZLINK_RUNNER_LOCATION_DOCKER_TIMEOUT_SECONDS}"
  local pool_size=$((location_max_port - location_min_port + 1))
  local start_port=$((location_min_port + RANDOM % pool_size))

  local image server_config
  local offset port name attempt create_output create_status container_id
  local start_output start_status running host_port

  read -r image <"${ZLINK_LOCATION_IMAGE_FILE}" || [[ -n "${image}" ]] || return 1
  # The name goes into the server's JSON file and must equal the namespace that
  # the role servers register.
  [[ "${namespace}" =~ ^[A-Za-z0-9._-]{1,64}$ ]] || {
    printf 'Invalid Location Store namespace: %s\n' "${namespace}" >&2
    return 1
  }

  for ((offset = 0; offset < pool_size; offset++)); do
    port=$((location_min_port + (start_port - location_min_port + offset) % pool_size))
    if ! zlink_location_port_is_available "${port}"; then
      continue
    fi

    name="${scope}-$$-${BASHPID}-${RANDOM}-${port}"
    attempt="${name}-$(date +%s%N)"
    printf 'location_start name=%s image=%s started_at=%s\n' "${name}" "${image}" "$(date -Is)" >&2
    # /data stays in the container: it survives stop/start and goes away with the container.
    if create_output="$(timeout -k 2s "${docker_timeout_seconds}s" docker create \
      --name "${name}" \
      --label "zlink.runner.attempt=${attempt}" \
      -p "127.0.0.1:${port}:2379" \
      "${image}" 2>&1)"; then
      create_status=0
    else
      create_status=$?
    fi

    container_id="$(printf '%s\n' "${create_output}" | awk '/^[0-9a-f]{12,64}$/ { print; exit }')"
    if [[ "${create_status}" != "0" || -z "${container_id}" ]]; then
      zlink_location_remove_attempt "${container_id}" "${attempt}"
      if zlink_location_is_bind_conflict "${create_output}"; then
        continue
      fi
      printf 'Failed to create Location server container %s (docker status %s)\n%s\n' \
        "${name}" "${create_status}" "${create_output}" >&2
      return 1
    fi

    # Replaces the default configuration of the image, which its health check reads too.
    # The port is published on 127.0.0.1 only, so the server may listen without TLS.
    server_config=""
    if ! server_config="$(mktemp)" ||
       ! printf '{"data":"/data/store","namespace":"%s","listen":"0.0.0.0:2379","allowPlaintext":true}\n' \
         "${namespace}" >"${server_config}" ||
       ! chmod 644 "${server_config}" ||
       ! timeout -k 2s "${docker_timeout_seconds}s" docker cp \
         "${server_config}" "${container_id}:/etc/zlink-location/location.json" >/dev/null; then
      [[ -z "${server_config}" ]] || rm -f "${server_config}"
      zlink_location_remove_attempt "${container_id}" "${attempt}"
      printf 'Failed to configure Location server container %s\n' "${name}" >&2
      return 1
    fi
    rm -f "${server_config}"

    if start_output="$(timeout -k 2s "${docker_timeout_seconds}s" docker start \
      "${container_id}" 2>&1)"; then
      start_status=0
    else
      start_status=$?
    fi
    if [[ "${start_status}" != "0" ]]; then
      zlink_location_remove_attempt "${container_id}" "${attempt}"
      if zlink_location_is_bind_conflict "${start_output}"; then
        continue
      fi
      printf 'Failed to start Location server container %s (docker status %s)\n%s\n' \
        "${name}" "${start_status}" "${start_output}" >&2
      return 1
    fi

    if ! zlink_location_wait_ready "${container_id}"; then
      zlink_location_remove_attempt "${container_id}" "${attempt}"
      return 1
    fi

    running="$(timeout -k 2s 5s docker inspect -f '{{.State.Running}}' \
      "${container_id}" 2>/dev/null || true)"
    host_port="$(timeout -k 2s 5s docker inspect \
      -f '{{(index (index .NetworkSettings.Ports "2379/tcp") 0).HostPort}}' \
      "${container_id}" 2>/dev/null || true)"
    if [[ "${running}" != "true" || "${host_port}" != "${port}" ]]; then
      zlink_location_remove_attempt "${container_id}" "${attempt}"
      printf 'Location server container %s did not bind the selected host port %s.\n' \
        "${name}" "${port}" >&2
      return 1
    fi

    printf 'location_started name=%s endpoint=http://127.0.0.1:%s\n' "${name}" "${host_port}" >&2
    printf '%s %s\n' "${container_id}" "${host_port}"
    return 0
  done

  printf 'No Location server port is available within %s-%s.\n' \
    "${location_min_port}" "${location_max_port}" >&2
  return 1
}

zlink_location_start_scoped_assign() {
  local container_var="$1"
  local host_port_var="$2"
  shift 2

  # These names must differ from the caller's variables, or printf -v would
  # assign the local ones.
  local zlink_started zlink_started_id zlink_started_port
  zlink_started="$(zlink_location_start_scoped "$@")" || return $?
  read -r zlink_started_id zlink_started_port <<<"${zlink_started}"
  if [[ -z "${zlink_started_id}" || -z "${zlink_started_port}" ]]; then
    printf 'Location server helper did not return container id and host port.\n' >&2
    return 1
  fi

  printf -v "${container_var}" '%s' "${zlink_started_id}"
  printf -v "${host_port_var}" '%s' "${zlink_started_port}"
}
