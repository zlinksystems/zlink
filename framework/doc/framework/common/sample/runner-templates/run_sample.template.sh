#!/usr/bin/env bash
set -euo pipefail

# Individual sample runner template.
#
# Configuration policy (sample-e2e-configuration-policy.ko.md) is normative here:
#   - Role servers receive ONE config file path. Nothing else.
#   - The standalone client receives explicit CLI options.
#   - No application setting is passed through environment variables.
#     Exporting a variable for a child process to read is the same violation.
#   - Runner-owned choices (docker image, readiness budget) are runner settings,
#     not an environment-variable interface for the application.
#
# It must not delete same-prefix Location server containers at startup.
# Expected layout:
#   samples/location-common.sh
#   samples/<language>/<Sample>/run_sample.sh
#   samples/<language>/<Sample>/config/<role>.json   <- checked-in defaults
#
# Runner order (policy section 7):
#   1. prepare run directory and ports
#   2. start the Location server, resolve the real endpoint
#   3. generate one config file per role
#   4. pass the config file path to each role executable
#   5. wait for readiness, then run the client self-check with CLI options
#   6. clean up processes, the Location server and generated config files

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../../location-common.sh"

# --- runner settings (not application configuration) -------------------------
LANGUAGE="java"
SAMPLE_NAME="ExampleSample"
LOCATION_MIN_PORT=24000
LOCATION_MAX_PORT=24099
APPLICATION_MIN_PORT=24100
APPLICATION_MAX_PORT=25999

# Java and Kotlin share Gradle output. Their sample and E2E runners use this
# build-only lock and release it before any role process starts.
run_build() {
  if [[ "${LANGUAGE}" == "java" || "${LANGUAGE}" == "kotlin" ]]; then
    flock --exclusive --close \
      "/tmp/zlink-framework-java-kotlin-sample-gradle-$(git -C "${SCRIPT_DIR}" rev-parse --show-toplevel | tr -d '\r\n' | sha256sum | cut -c1-16).lock" "$@"
    return
  fi
  "$@"
}

LOCATION_SCOPE="zlink-location-${LANGUAGE}-sample"
LOCATION_NAMESPACE="${SAMPLE_NAME}-${LANGUAGE}-$$-${RANDOM}"
RUN_DIR="${SCRIPT_DIR}/run/$(date +%Y%m%d-%H%M%S)-$$"
LOG_DIR="${RUN_DIR}/logs"
CONF_DIR="${RUN_DIR}/config"
LOCATION_CONTAINER_ID=""
LOCATION_ENDPOINT=""

cleanup() {
  local status="$?"
  set +e
  # Stop only server/client processes started by this script.
  # kill "${SERVER_PID}" >/dev/null 2>&1 || true
  # Stop only the Location server container started by this script.
  if [[ -n "${LOCATION_CONTAINER_ID}" ]]; then
    zlink_location_remove_by_id "${LOCATION_CONTAINER_ID}" || true
  fi
  # Remove generated role config files (they may carry secrets).
  rm -rf "${CONF_DIR}"
  return "${status}"
}
trap cleanup EXIT

# 1. run directory and ports
mkdir -p "${LOG_DIR}"
mkdir -p "${CONF_DIR}"
chmod 700 "${CONF_DIR}"
echo "log_dir=${LOG_DIR}"

# Reserve application ports inside this language's assigned range. The helper
# verifies every candidate by binding to loopback; it does not derive an
# unchecked consecutive port block.
# API_PORT="$(reserve_verified_loopback_port \
#   "${APPLICATION_MIN_PORT}" "${APPLICATION_MAX_PORT}")"

# 2. Location server. The helper returns after the server accepts requests.
zlink_location_start_scoped_assign \
  LOCATION_CONTAINER_ID \
  location_host_port \
  "${LOCATION_SCOPE}" \
  "${LOCATION_NAMESPACE}" \
  "${LOCATION_MIN_PORT}" \
  "${LOCATION_MAX_PORT}"
LOCATION_ENDPOINT="http://127.0.0.1:${location_host_port}"

# 3. one config file per role.
#    The runner does NOT author the config schema. It copies the role's
#    checked-in config file and substitutes only the values it owns for this run
#    (ports, the real Location server endpoint, the per-run namespace, the run directory).
#    Defaults and the meaning of each setting stay in the checked-in file and in
#    the application's Configuration boundary -- never re-implemented in shell.
#
#    The checked-in file carries placeholders for exactly those values, e.g.
#      config/api.json:
#        { "endpoints": { "api": "@API_ENDPOINT@" },
#          "location": { "endpoint": "@LOCATION_ENDPOINT@", "namespace": "@LOCATION_NAMESPACE@" },
#          "logging": { "directory": "@LOG_DIR@" } }
write_role_config() {
  local role="$1"
  local source="${SCRIPT_DIR}/config/${role}.json"
  local path="${CONF_DIR}/${role}.json"

  [[ -f "${source}" ]] || { echo "missing role config: ${source}" >&2; return 1; }

  sed -e "s|@API_ENDPOINT@|tcp://127.0.0.1:${API_PORT}|g" \
      -e "s|@LOCATION_ENDPOINT@|${LOCATION_ENDPOINT}|g" \
      -e "s|@LOCATION_NAMESPACE@|${LOCATION_NAMESPACE}|g" \
      -e "s|@LOG_DIR@|${LOG_DIR}|g" \
      "${source}" >"${path}"
  chmod 600 "${path}"

  # Fail fast if any placeholder survived -- a missing substitution must not
  # reach the application as a literal token.
  if grep -q '@[A-Z_]*@' "${path}"; then
    echo "unsubstituted placeholder in ${path}" >&2
    return 1
  fi
  echo "${path}"
}

# API_CONFIG="$(write_role_config api)"

# 4-5. start role servers with a config file path, then run the client
#      self-check. Each server role has its own entry point -- do not switch
#      roles with --role/--mode on one executable. The client is not a framework
#      host, so it takes explicit CLI options instead of a config file.
#
#      The self-check's exit status is the verdict. Do not print a pass line
#      unless it actually succeeded (`set -e` already aborts on a non-zero exit,
#      so reaching the echo means every step above passed).
#
# run_build build_sample >"${LOG_DIR}/build.log" 2>&1
# start_api_server --config "${API_CONFIG}" >"${LOG_DIR}/api.log" 2>&1 &
# SERVER_PID="$!"
# wait_for_readiness
# run_client_self_check \
#   --endpoint "tcp://127.0.0.1:${API_PORT}" \
#   >"${LOG_DIR}/client.log" 2>&1
#
# echo "${SAMPLE_NAME} sample result=passed"

echo "template: fill in the commented steps above before using this runner" >&2
exit 1
