#!/usr/bin/env bash

# Starts and removes the Location server container of one sample run. runner-common.sh sources
# this file. It keeps to bash 3.2, which macOS ships.

# Bound configuration and cleanup separately from container provisioning.
readonly ZLINK_RUNNER_LOCATION_DOCKER_TIMEOUT_SECONDS=10
# The image is downloaded once per machine, before the first container is created.
readonly ZLINK_RUNNER_LOCATION_PULL_TIMEOUT_SECONDS=300
# A started server must announce that it is ready within this many seconds.
readonly ZLINK_RUNNER_LOCATION_READY_TIMEOUT_SECONDS=60

# The only place that names the image and its version. The Java and Kotlin runners share it.
ZLINK_LOCATION_IMAGE_FILE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/location-server-image.txt"

zlink_location_is_bind_conflict() {
  grep -Eqi 'address already in use|port is already allocated|failed to bind host port' <<<"$1"
}

# Takes the id, or the "<id> <port>" of zlink_location_start_scoped.
zlink_location_remove_by_id() {
  local container_id="${1%% *}"

  [[ "${container_id}" =~ ^[0-9a-f]{12,64}$ ]] || return 1
  timeout -k 2s "${ZLINK_RUNNER_LOCATION_DOCKER_TIMEOUT_SECONDS}s" docker rm -fv \
    "${container_id}" >/dev/null 2>&1
}

# Removes the container of a failed attempt. A docker create that timed out or was interrupted
# returned no id, so look the id up by the name, which only this attempt used. Docker may still be
# creating the container then, so look for about a second.
zlink_location_remove_attempt() {
  local container_id="$1"
  local name="$2"

  for _ in 1 2 3 4 5; do
    [[ ! "${container_id}" =~ ^[0-9a-f]{12,64}$ ]] || break
    sleep 0.2
    container_id="$(timeout -k 2s 5s docker inspect --type container \
      -f '{{.Id}}' "${name}" 2>/dev/null || true)"
  done
  if [[ "${container_id}" =~ ^[0-9a-f]{12,64}$ ]]; then
    zlink_location_remove_by_id "${container_id}" || true
  fi
}

zlink_location_require_image() {
  local image="$1"

  if timeout -k 2s 5s docker image inspect "${image}" >/dev/null 2>&1; then
    return 0
  fi
  printf 'Pulling the Location server image %s\n' "${image}" >&2
  if ! timeout -k 2s "${ZLINK_RUNNER_LOCATION_PULL_TIMEOUT_SECONDS}s" docker pull --quiet \
      "${image}" >/dev/null; then
    printf 'The Location server image %s is not available. In a source checkout, build it with %s\n' \
      "${image}" 'scripts/location-server/image.sh.' >&2
    return 1
  fi
}

# Waits for the line that the server writes to stdout once it accepts requests. The published
# port accepts TCP before that, so a port check is not enough. Call it again after a scenario
# starts a stopped container; the line of the earlier start does not count.
zlink_location_wait_ready() {
  local container_id="$1"
  local deadline=$((SECONDS + ZLINK_RUNNER_LOCATION_READY_TIMEOUT_SECONDS))
  local started_at

  started_at="$(timeout -k 2s 5s docker inspect -f '{{.State.StartedAt}}' \
    "${container_id}")" || return 1
  while (( SECONDS < deadline )); do
    if timeout -k 2s 5s docker logs --since "${started_at}" "${container_id}" 2>/dev/null \
        | grep -E '^\{"version":"[^"]*","listen":"[^"]*"\}$' >/dev/null; then
      return 0
    fi
    if [[ "$(timeout -k 2s 5s docker inspect -f '{{.State.Running}}' \
        "${container_id}" 2>/dev/null)" == "false" ]]; then
      break
    fi
    sleep 0.1
  done

  printf 'Location server container %s did not become ready.\n' "${container_id}" >&2
  timeout -k 2s 5s docker logs --tail 20 "${container_id}" >&2 || true
  return 1
}

# Prints "<container id> <host port>". Runs in the command substitution of
# zlink_location_start_scoped_assign, so its EXIT trap removes the container of an attempt that
# fails or is interrupted before the caller knows the id.
zlink_location_start_scoped() {
  local scope="$1"
  local namespace="$2"
  local image server_config range_size start_offset offset host_port shell_pid
  local create_output create_status start_output start_status running published_port
  zlink_sample_require_port_pool || return 1

  read -r image <"${ZLINK_LOCATION_IMAGE_FILE}" || [[ -n "${image}" ]] || return 1
  # The namespace goes into the server's JSON file, and the roles register the same one.
  if [[ ! "${namespace}" =~ ^[A-Za-z0-9._-]{1,64}$ ]]; then
    printf 'Invalid Location Store namespace: %s\n' "${namespace}" >&2
    return 1
  fi
  zlink_location_require_image "${image}" || return 1

  attempt_id=""
  attempt_name=""
  server_config="$(mktemp)" || return 1
  attempt_config="${server_config}"
  trap 'rm -f "${attempt_config}"
    [[ -z "${attempt_name}" ]] || zlink_location_remove_attempt "${attempt_id}" "${attempt_name}"' EXIT
  # The port is published on 127.0.0.1 only, so the server may listen without TLS.
  printf '{"data":"/data/store","namespace":"%s","listen":"0.0.0.0:2379","allowPlaintext":true}\n' \
    "${namespace}" >"${server_config}"
  # The server does not run as this user.
  chmod 644 "${server_config}"

  range_size=$((ZLINK_SAMPLE_LOCATION_PORT_MAX - ZLINK_SAMPLE_LOCATION_PORT_MIN + 1))
  start_offset=$((RANDOM % range_size))
  # The PID of this subshell; `$$` is the script's PID in every subshell.
  shell_pid="$(exec sh -c 'echo "${PPID}"')"
  for ((offset=0; offset<range_size; offset++)); do
    host_port=$((ZLINK_SAMPLE_LOCATION_PORT_MIN + (start_offset + offset) % range_size))
    if ! zlink_sample_reserve_ports_in_range 1 "${host_port}" "${host_port}" \
        >/dev/null 2>&1; then
      continue
    fi

    attempt_id=""
    attempt_name="${scope}-$$-${shell_pid}-${RANDOM}-${host_port}"
    create_status=0
    create_output="$(timeout -k 2s "${ZLINK_CONTAINER_SETUP_SECONDS}s" \
      docker create --name "${attempt_name}" -p "127.0.0.1:${host_port}:2379" \
      "${image}" 2>&1)" || create_status=$?
    # Not awk: mawk, the default of Ubuntu and Debian, has no {n,m} intervals.
    attempt_id="$(printf '%s\n' "${create_output}" | grep -Ex '[0-9a-f]{12,64}' | head -n 1 || true)"
    if [[ "$create_status" == 124 || "$create_status" == 137 ]]; then
      printf 'Container create did not finish within %s seconds (exit=%s)\n' \
        "$ZLINK_CONTAINER_SETUP_SECONDS" "$create_status" >&2
      return "$create_status"
    fi
    if [[ "${create_status}" != "0" || -z "${attempt_id}" ]]; then
      if zlink_location_is_bind_conflict "${create_output}"; then
        zlink_location_remove_attempt "${attempt_id}" "${attempt_name}"
        continue
      fi
      printf 'Failed to create Location server container %s (docker status %s)\n%s\n' \
        "${attempt_name}" "${create_status}" "${create_output}" >&2
      return 1
    fi

    # Replaces the default configuration of the image, which its health check reads too.
    if ! timeout -k 2s "${ZLINK_RUNNER_LOCATION_DOCKER_TIMEOUT_SECONDS}s" docker cp \
        "${server_config}" "${attempt_id}:/etc/zlink-location/location.json" >/dev/null; then
      printf 'Failed to configure Location server container %s\n' "${attempt_name}" >&2
      return 1
    fi

    start_status=0
    start_output="$(timeout -k 2s "${ZLINK_CONTAINER_SETUP_SECONDS}s" \
      docker start "${attempt_id}" 2>&1)" || start_status=$?
    if [[ "$start_status" == 124 || "$start_status" == 137 ]]; then
      printf 'Container start did not finish within %s seconds (exit=%s)\n' \
        "$ZLINK_CONTAINER_SETUP_SECONDS" "$start_status" >&2
      return "$start_status"
    fi
    if [[ "${start_status}" != "0" ]]; then
      if zlink_location_is_bind_conflict "${start_output}"; then
        zlink_location_remove_attempt "${attempt_id}" "${attempt_name}"
        continue
      fi
      printf 'Failed to start Location server container %s (docker status %s)\n%s\n' \
        "${attempt_name}" "${start_status}" "${start_output}" >&2
      return 1
    fi

    zlink_location_wait_ready "${attempt_id}" || return 1
    running="$(timeout -k 2s 5s docker inspect -f '{{.State.Running}}' \
      "${attempt_id}" 2>/dev/null || true)"
    published_port="$(timeout -k 2s 5s docker inspect \
      -f '{{(index (index .NetworkSettings.Ports "2379/tcp") 0).HostPort}}' \
      "${attempt_id}" 2>/dev/null || true)"
    if [[ "${running}" != "true" || "${published_port}" != "${host_port}" ]]; then
      printf 'Location server container %s did not bind the selected host port %s.\n' \
        "${attempt_name}" "${host_port}" >&2
      return 1
    fi

    rm -f "${server_config}"
    # The caller may be gone. Then this write ends the subshell, and its trap removes the container.
    printf '%s %s\n' "${attempt_id}" "${host_port}" || return 1
    trap - EXIT
    return 0
  done

  attempt_name=""
  printf 'No bindable Location server host port remained in %s-%s for %s.\n' \
    "${ZLINK_SAMPLE_LOCATION_PORT_MIN}" "${ZLINK_SAMPLE_LOCATION_PORT_MAX}" "${scope}" >&2
  return 1
}

# Starts the Location server of this run and sets the three values that the runner needs:
# location_container_id for cleanup, location_endpoint and location_namespace for the
# configuration files of the roles.
zlink_sample_start_location() {
  local scope="$1"
  location_namespace="${scope#zlink-location-}-$$-${RANDOM}"
  # One assignment, so that cleanup knows the container as soon as this shell does.
  location_container_id="$(zlink_location_start_scoped "${scope}" "${location_namespace}")" \
    || return $?
  location_endpoint="http://127.0.0.1:${location_container_id#* }"
  location_container_id="${location_container_id% *}"
  printf 'location_started container=%s endpoint=%s namespace=%s\n' \
    "${location_container_id}" "${location_endpoint}" "${location_namespace}" >&2
}
