#!/usr/bin/env bash

readonly ZLINK_LOCATION_DOCKER_TIMEOUT_SECONDS=10
ZLINK_LOCATION_IMAGE_FILE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/location-server-image.txt"

zlink_location_remove_by_id() {
  local container_id="${1:-}"
  [[ "${container_id}" =~ ^[0-9a-f]{12,64}$ ]] || return 0
  local output status inspect_output inspect_status
  if output="$(timeout -k 2s "${ZLINK_LOCATION_DOCKER_TIMEOUT_SECONDS}s" docker rm -fv "${container_id}" 2>&1)"; then
    return 0
  else
    status=$?
  fi
  if inspect_output="$(timeout -k 2s 5s docker inspect --type container "${container_id}" 2>&1)"; then
    inspect_status=0
  else
    inspect_status=$?
  fi
  if [[ "${inspect_status}" != 0 ]] && grep -Eqi 'no such (object|container)' <<<"${inspect_output}"; then
    return 0
  fi
  printf 'Failed to remove Location server container %s (rm exit %s, inspect exit %s): %s %s\n' "${container_id}" "${status}" "${inspect_status}" "${output}" "${inspect_output}" >&2
  return "${status}"
}

zlink_location_remove_attempt() {
  local container_id="${1:-}" name="${2:-}" lookup_output="" lookup_status=0
  [[ -n "${name}" ]] || return 0
  for _ in 1 2 3 4 5; do
    [[ "${container_id}" =~ ^[0-9a-f]{12,64}$ ]] && break
    sleep 0.2
    if lookup_output="$(timeout -k 2s 5s docker inspect --type container -f '{{.Id}}' "${name}" 2>&1)"; then
      container_id="${lookup_output}"
      lookup_status=0
    else
      lookup_status=$?
      if grep -Eqi 'no such (object|container)' <<<"${lookup_output}"; then return 0; fi
    fi
  done
  if [[ ! "${container_id}" =~ ^[0-9a-f]{12,64}$ ]] && [[ "${lookup_status}" != 0 ]]; then
    if grep -Eqi 'no such (object|container)' <<<"${lookup_output}"; then return 0; fi
    printf 'Failed to inspect Location server attempt %s: %s\n' "${name}" "${lookup_output}" >&2
    return "${lookup_status}"
  fi
  zlink_location_remove_by_id "${container_id}"
}

zlink_location_is_bind_conflict() {
  grep -Eqi 'address already in use|port is already allocated|failed to bind host port' <<<"${1:-}"
}

zlink_location_start_scoped() {
  local scope="$1" image namespace config port name output id ready attempt status started_at published_port i
  image="$(<"${ZLINK_LOCATION_IMAGE_FILE}")"
  namespace="${scope}-$$-${RANDOM}"
  if ! timeout -k 2s 5s docker image inspect "${image}" >/dev/null 2>&1; then
    timeout -k 2s 300s docker pull --quiet "${image}" >/dev/null || return 1
  fi
  config="$(mktemp)" || return 1
  ZLINK_LOCATION_CONFIG="${config}"
  ZLINK_LOCATION_PENDING_ID=""
  ZLINK_LOCATION_PENDING_NAME=""
  ZLINK_LOCATION_KEEP=0
  trap 'rm -f "${ZLINK_LOCATION_CONFIG:-}"; if [[ "${ZLINK_LOCATION_KEEP:-0}" != 1 ]]; then zlink_location_remove_attempt "${ZLINK_LOCATION_PENDING_ID:-}" "${ZLINK_LOCATION_PENDING_NAME:-}"; fi' EXIT
  printf '{"data":"/data/store","namespace":"%s","listen":"0.0.0.0:2379","allowPlaintext":true}\n' "${namespace}" >"${config}" || return 1
  chmod 644 "${config}" || return 1
  for ((attempt=0; attempt<100; attempt++)); do
    port=$((22000 + RANDOM % 100))
    zlink_redis_port_is_available "${port}" || continue
    name="zlink-location-${scope}-$$-${RANDOM}-${port}"
    ZLINK_LOCATION_PENDING_NAME="${name}"
    if output="$(timeout -k 2s "${ZLINK_LOCATION_DOCKER_TIMEOUT_SECONDS}s" docker create --name "${name}" -p "127.0.0.1:${port}:2379" "${image}" 2>&1)"; then
      status=0
    else
      status=$?
    fi
    id="$(printf '%s\n' "${output}" | grep -E '^[0-9a-f]{12,64}$' | head -n1)"
    ZLINK_LOCATION_PENDING_ID="${id}"
    if [[ "${status}" != 0 || -z "${id}" ]]; then
      if zlink_location_is_bind_conflict "${output}"; then
        zlink_location_remove_attempt "${id}" "${name}" || return $?
        ZLINK_LOCATION_PENDING_ID=""
        ZLINK_LOCATION_PENDING_NAME=""
        continue
      fi
      echo "Failed to create Location server container ${name} (exit ${status}): ${output}" >&2
      return 1
    fi
    if ! timeout -k 2s "${ZLINK_LOCATION_DOCKER_TIMEOUT_SECONDS}s" docker cp "${config}" "${id}:/etc/zlink-location/location.json" >/dev/null; then
      echo "Failed to configure Location server container ${name}." >&2
      return 1
    fi
    if output="$(timeout -k 2s "${ZLINK_LOCATION_DOCKER_TIMEOUT_SECONDS}s" docker start "${id}" 2>&1)"; then
      status=0
    else
      status=$?
    fi
    if [[ "${status}" != 0 ]] && zlink_location_is_bind_conflict "${output}"; then
      zlink_location_remove_attempt "${id}" "${name}" || return $?
      ZLINK_LOCATION_PENDING_ID=""; ZLINK_LOCATION_PENDING_NAME=""
      continue
    elif [[ "${status}" != 0 ]] || [[ "$(timeout -k 2s 5s docker inspect -f '{{.State.Running}}' "${id}" 2>/dev/null || true)" != true ]]; then
      echo "Failed to start Location server container ${name} (exit ${status}): ${output}" >&2
      return 1
    fi
    ready=0
    started_at="$(timeout -k 2s 5s docker inspect -f '{{.State.StartedAt}}' "${id}" 2>/dev/null || true)"
    for ((i=0; i<600; i++)); do
      if timeout -k 2s 5s docker logs --since "${started_at}" "${id}" 2>/dev/null | grep -Eq '^\{"version":"[^"]*","listen":"[^"]*"\}$'; then ready=1; break; fi
      [[ "$(timeout -k 2s 5s docker inspect -f '{{.State.Running}}' "${id}" 2>/dev/null || true)" == true ]] || break
      sleep 0.1
    done
    if [[ "${ready}" != 1 ]]; then
      echo "Location server container ${name} did not become ready." >&2
      timeout -k 2s 5s docker logs --tail 20 "${id}" >&2 || true
      return 1
    fi
    published_port="$(timeout -k 2s 5s docker inspect -f '{{(index (index .NetworkSettings.Ports "2379/tcp") 0).HostPort}}' "${id}" 2>/dev/null || true)"
    if [[ "${published_port}" != "${port}" ]]; then
      echo "Location server container ${name} did not bind the selected host port ${port}." >&2
      return 1
    fi
    printf '%s %s %s\n' "${id}" "http://127.0.0.1:${port}" "${namespace}" || return 1
    ZLINK_LOCATION_KEEP=1
    return 0
  done
  echo "No Location server port became available." >&2
  return 1
}
