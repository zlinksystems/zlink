#!/usr/bin/env bash

# Tests the runner mechanisms that a passing sample does not show: picking the JDK
# the Gradle toolchain compiles with (gradle/zlink-jvm-runtime.sh), selecting the
# shared Gradle root (runner-common.sh), and removing the Location server container
# when a run fails (location-common.sh). CI has a single JDK, so the local toolchain
# selection is not exercised there (#517).
#
# Both directions are asserted: a fixture JDK that satisfies the pinned version
# is selected, and one that does not is refused with the message that names it.
#
# Run: bash framework/languages/java/samples/runner-common-test.sh

set -uo pipefail

SAMPLES_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEST_ROOT="$(mktemp -d)"
PASS=0
FAILED=0

cleanup() {
  rm -rf -- "${TEST_ROOT}"
}
trap cleanup EXIT

pass() {
  PASS=$((PASS + 1))
  printf 'ok %d - %s\n' "${PASS}" "$1"
}

fail() {
  FAILED=$((FAILED + 1))
  printf 'FAIL - %s\n' "$1" >&2
}

check() {
  local description="$1"
  local expected="$2"
  local actual="$3"
  if [[ "${expected}" == "${actual}" ]]; then
    pass "${description}"
  else
    fail "${description}: expected [${expected}], got [${actual}]"
  fi
}

check_contains() {
  local description="$1"
  local haystack="$2"
  local needle="$3"
  if [[ "${haystack}" == *"${needle}"* ]]; then
    pass "${description}"
  else
    fail "${description}: [${needle}] is missing from [${haystack}]"
  fi
}

# A JDK layout is a directory with a release file; 77 is a version no real
# installation can have, so only these fixtures can satisfy the fixture baseline.
make_jdk() {
  local home="${TEST_ROOT}/$1"
  local version="$2"
  mkdir -p "${home}/bin"
  printf 'JAVA_VERSION="%s"\nOS_ARCH="x86_64"\n' "${version}" >"${home}/release"
  printf '#!/bin/sh\necho "%s"\n' "${version}" >"${home}/bin/java"
  chmod +x "${home}/bin/java"
  printf '%s\n' "${home}"
}

JDK_TOOLCHAIN="$(make_jdk jdk-77 '77.0.1')"
JDK_OLD="$(make_jdk jdk-22 '22.0.2')"
JDK_NEAR="$(make_jdk jdk-770 '770.1')"

BASELINE_FIXTURE="${TEST_ROOT}/baseline.settings.gradle.kts"
printf 'val zlinkJavaLanguageVersion = 77\n' >"${BASELINE_FIXTURE}"
BASELINE_WITHOUT_VERSION="${TEST_ROOT}/no-version.settings.gradle.kts"
printf 'rootProject.name = "x"\n' >"${BASELINE_WITHOUT_VERSION}"

gradle_properties_home() {
  local home="${TEST_ROOT}/$1"
  shift
  mkdir -p "${home}/.gradle"
  local joined=""
  local path
  for path in "$@"; do
    joined="${joined:+${joined},}${path}"
  done
  printf 'org.gradle.java.installations.paths=%s\n' "${joined}" \
    >"${home}/.gradle/gradle.properties"
  printf '%s\n' "${home}"
}

# --- the version pinned by the real baseline is readable ---------------------

(
  source "${SAMPLES_DIR}/gradle/zlink-jvm-runtime.sh"
  version="$(zlink_jvm_toolchain_version)"
  [[ "${version}" =~ ^[0-9]+$ ]] || exit 1
)
check 'the real baseline settings still expose the toolchain version' '0' "$?"

# --- version matching, both directions --------------------------------------

(
  source "${SAMPLES_DIR}/gradle/zlink-jvm-runtime.sh"
  zlink_jvm_home_is_version "${JDK_TOOLCHAIN}" 77
)
check 'a JDK 77 release file satisfies version 77' '0' "$?"

(
  source "${SAMPLES_DIR}/gradle/zlink-jvm-runtime.sh"
  zlink_jvm_home_is_version "${JDK_NEAR}" 77
)
check 'a JDK 770 release file does not satisfy version 77' '1' "$?"

(
  source "${SAMPLES_DIR}/gradle/zlink-jvm-runtime.sh"
  zlink_jvm_home_is_version "${TEST_ROOT}/absent" 77
)
check 'a directory without a release file satisfies nothing' '1' "$?"

# --- selection: JAVA_HOME already holds the toolchain JDK -------------------

selected="$(
  source "${SAMPLES_DIR}/gradle/zlink-jvm-runtime.sh"
  ZLINK_JVM_BASELINE_SETTINGS="${BASELINE_FIXTURE}"
  HOME="$(gradle_properties_home home-empty)"
  JAVA_HOME="${JDK_TOOLCHAIN}"
  PATH="${JDK_TOOLCHAIN}/bin:${PATH}"
  zlink_jvm_require_toolchain_runtime >/dev/null 2>&1 || exit 1
  # JAVA_HOME is handed to launchers in native form; compare it in shell form.
  zlink_jvm_shell_path "${JAVA_HOME}"
)"
check 'a matching JAVA_HOME is kept' "${JDK_TOOLCHAIN}" "${selected}"

# --- selection: the #517 machine, default java older than the toolchain -----

selected="$(
  source "${SAMPLES_DIR}/gradle/zlink-jvm-runtime.sh"
  ZLINK_JVM_BASELINE_SETTINGS="${BASELINE_FIXTURE}"
  HOME="$(gradle_properties_home home-configured "${JDK_TOOLCHAIN}")"
  unset JAVA_HOME
  PATH="${JDK_OLD}/bin:${PATH}"
  zlink_jvm_require_toolchain_runtime >/dev/null 2>&1 || exit 1
  zlink_jvm_shell_path "${JAVA_HOME}"
)"
check 'an older java on PATH is replaced by the toolchain JDK' "${JDK_TOOLCHAIN}" "${selected}"

first_on_path="$(
  source "${SAMPLES_DIR}/gradle/zlink-jvm-runtime.sh"
  ZLINK_JVM_BASELINE_SETTINGS="${BASELINE_FIXTURE}"
  HOME="$(gradle_properties_home home-configured2 "${JDK_TOOLCHAIN}")"
  unset JAVA_HOME
  PATH="${JDK_OLD}/bin:${PATH}"
  zlink_jvm_require_toolchain_runtime >/dev/null 2>&1 || exit 1
  printf '%s\n' "${PATH%%:*}"
)"
check 'the toolchain JDK also leads PATH' "${JDK_TOOLCHAIN}/bin" "${first_on_path}"

# --- refusal: no installation of the pinned version -------------------------

message="$(
  source "${SAMPLES_DIR}/gradle/zlink-jvm-runtime.sh"
  ZLINK_JVM_BASELINE_SETTINGS="${BASELINE_FIXTURE}"
  HOME="$(gradle_properties_home home-old "${JDK_OLD}" "${JDK_NEAR}")"
  JAVA_HOME="${JDK_OLD}"
  PATH="${JDK_OLD}/bin:${PATH}"
  zlink_jvm_require_toolchain_runtime 2>&1 >/dev/null
  printf 'status=%s\n' "$?"
)"
check_contains 'a machine without the pinned JDK fails' "${message}" 'JDK 77 was not found'
check_contains 'the refusal names the file that pins the version' "${message}" 'baseline.settings.gradle.kts'
check_contains 'the refusal reports failure' "${message}" 'status=1'

message="$(
  source "${SAMPLES_DIR}/gradle/zlink-jvm-runtime.sh"
  ZLINK_JVM_BASELINE_SETTINGS="${BASELINE_WITHOUT_VERSION}"
  zlink_jvm_require_toolchain_runtime 2>&1 >/dev/null
  printf 'status=%s\n' "$?"
)"
check_contains 'a baseline without the version constant fails' "${message}" \
  'Java toolchain version is missing'
check_contains 'the missing constant reports failure' "${message}" 'status=1'

# --- the runners ask the owner before they start a JVM artifact -------------
# The unit checks above cover the decision; these two cover the wiring, which
# only an end-to-end run would otherwise catch.

check 'the sample runners ask for the toolchain JDK' 'asks' \
  "$(grep -q 'zlink_jvm_require_toolchain_runtime' "${SAMPLES_DIR}/runner-common.sh" \
    && echo asks || echo missing)"

SMOKE_RUNNER="${SAMPLES_DIR}/../../cpp/cross-language/run_cross_language_smoke.sh"
check 'the cross-language smoke loads the same owner' 'loads' \
  "$(grep -q 'samples/gradle/zlink-jvm-runtime.sh' "${SMOKE_RUNNER}" \
    && echo loads || echo missing)"
check 'the cross-language smoke asks before it starts the Java host' 'asks' \
  "$(awk '/^start_java\(\)/,/^}/' "${SMOKE_RUNNER}" \
    | grep -q 'zlink_jvm_require_toolchain_runtime' && echo asks || echo missing)"

# --- sample Gradle builds use the shared root -------------------------------

if ! command -v flock >/dev/null 2>&1; then
  printf 'skip - sample Gradle root check needs flock\n'
else
  GRADLE_ROOT="${TEST_ROOT}/samples"
  mkdir -p "${GRADLE_ROOT}/java/Bingo" "${GRADLE_ROOT}/kotlin/ZoneWorld"
  printf 'rootProject.name = "shared-root"\n' >"${GRADLE_ROOT}/settings.gradle.kts"
  cat >"${GRADLE_ROOT}/gradlew" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$PWD" "$@" >"${ZLINK_GRADLE_CAPTURE}"
EOF
  chmod +x "${GRADLE_ROOT}/gradlew"

  for sample in java/Bingo kotlin/ZoneWorld; do
    capture="${TEST_ROOT}/${sample//\//-}.args"
    (
      cd "${GRADLE_ROOT}/${sample}" || exit 1
      source "${SAMPLES_DIR}/runner-common.sh" || exit 1
      ZLINK_SAMPLES_ROOT="${GRADLE_ROOT}"
      export ZLINK_GRADLE_CAPTURE="${capture}"
      gradle_run :Client:installDist --offline
    )
    check "${sample} build succeeds" '0' "$?"
    check "${sample} uses the shared root and qualified task" \
      "$(printf '%s\n' "${GRADLE_ROOT}" --no-daemon --no-parallel --max-workers=1 \
        ":${sample//\//:}:Client:installDist" --offline --quiet)" \
      "$(cat "${capture}" 2>/dev/null)"
    check "${sample} does not stage settings" '1' \
      "$(test -e "${GRADLE_ROOT}/${sample}/settings.gradle.kts"; echo $?)"
  done
fi

# --- the Location server container of a run -----------------------------------
# A stand-in for docker keeps one directory per container, so these checks need no Docker.

LOCATION_BIN="${TEST_ROOT}/location-bin"
mkdir -p "${LOCATION_BIN}"
cat >"${LOCATION_BIN}/docker" <<'EOF'
#!/usr/bin/env bash
state="${FAKE_DOCKER_STATE}"
last="${!#}"
case "$1" in
  image) [[ "${FAKE_DOCKER_MODE}" != no-image ]] ;;
  pull) echo 'manifest unknown' >&2; exit 1 ;;
  create)
    number=$(( $(wc -l <"${state}/created") + 1 ))
    id="$(printf '%064x' "${number}")"
    if [[ "${FAKE_DOCKER_MODE}" == *-creating ]]; then
      # The daemon finishes the container after its client got the signal.
      set -m
      { sleep 0.3; printf '%s %s\n' "$3" "${last}" >>"${state}/created"; mkdir "${state}/${id}"; } &
      touch "${state}/creating"
      sleep 10
    fi
    printf '%s %s\n' "$3" "${last}" >>"${state}/created"
    mkdir "${state}/${id}"
    printf '%s\n' "$5" >"${state}/${id}/publish"
    [[ "$FAKE_DOCKER_MODE" != create-timeout ]] || exit 124
    echo "${id}"
    ;;
  cp) cp "$2" "${state}/${3%%:*}/location.json" ;;
  start)
    if [[ "${FAKE_DOCKER_MODE}" == conflict && ! -e "${state}/conflicted" ]]; then
      touch "${state}/conflicted"
      echo 'Bind for 127.0.0.1 failed: port is already allocated' >&2
      exit 1
    fi
    echo "$2"
    ;;
  logs) [[ "${FAKE_DOCKER_MODE}" == *-ready && ! -e "${state}/ready" ]] || echo '{"version":"0","listen":"0.0.0.0:2379"}' ;;
  inspect)
    case "$*" in
      *.Id*)
        number="$(grep -n "^${last} " "${state}/created" | cut -d: -f1)"
        [[ -n "${number}" ]] && printf '%064x\n' "${number}"
        ;;
      *StartedAt*) echo 2026-01-01T00:00:00Z ;;
      *Running*) [[ "${FAKE_DOCKER_MODE}" == stopped-ready ]] && echo false || echo true ;;
      *HostPort*) IFS=: read -r _ port _ <"${state}/${last}/publish"; echo "${port}" ;;
    esac
    ;;
  rm) rm -r "${state}/${last}" ;;
esac
EOF
chmod +x "${LOCATION_BIN}/docker"

# Prints what a runner sees after it asked for a Location server in the given mode.
location_run() {
  export FAKE_DOCKER_MODE="$1"
  export FAKE_DOCKER_STATE="${TEST_ROOT}/location-$1"
  mkdir -p "${FAKE_DOCKER_STATE}"
  : >"${FAKE_DOCKER_STATE}/created"
  (
    source "${SAMPLES_DIR}/runner-common.sh" || exit 1
    zlink_sample_configure_port_pool java
    zlink_sample_reserve_ports_in_range() { :; }
    PATH="${LOCATION_BIN}:${PATH}"
    pids=()
    runner="$(exec sh -c 'echo "${PPID}"')"
    printf '%s\n' "${runner}" >"${FAKE_DOCKER_STATE}/runner"
    # As the samples do.
    trap 'cleanup 2>/dev/null' EXIT
    zlink_sample_start_location zlink-location-java-sample-test 2>"$FAKE_DOCKER_STATE/setup.log" || exit $?
    printf '%s\n' "${location_endpoint}" "${location_namespace}" >"${FAKE_DOCKER_STATE}/result"
    cat "${FAKE_DOCKER_STATE}/${location_container_id}/location.json" \
      >"${FAKE_DOCKER_STATE}/config"
    trap - EXIT
    (exit 1)
    cleanup 2>/dev/null
    exit 0
  )
}
location_left() {
  find "${TEST_ROOT}/location-$1" -mindepth 1 -maxdepth 1 -type d | wc -l | tr -d ' '
}

location_run ready-server
check 'a run gets a Location server' '0' "$?"
{ read -r endpoint; read -r namespace; } <"${TEST_ROOT}/location-ready-server/result"
check 'the server gets the namespace of the run' \
  "{\"data\":\"/data/store\",\"namespace\":\"${namespace}\",\"listen\":\"0.0.0.0:2379\",\"allowPlaintext\":true}" \
  "$(cat "${TEST_ROOT}/location-ready-server/config")"
read -r name image <"${TEST_ROOT}/location-ready-server/created"
check 'the endpoint has the published port' "http://127.0.0.1:${name##*-}" "${endpoint}"
check 'the container name shows language and sample' 'zlink-location-java-sample-test' \
  "${name:0:31}"
check 'the image comes from the shared file' \
  "$(cat "${SAMPLES_DIR}/../location-server-image.txt")" "${image}"
check 'cleanup removes the container of a failed run' '0' "$(location_left ready-server)"

location_run create-timeout
check 'the container timeout keeps its exit code' '124' "$?"
check 'the timeout identifies container setup and its budget' '1' \
  "$(grep -Ec 'Container create did not finish within [0-9]+ seconds \(exit=124\)' \
    "$TEST_ROOT/location-create-timeout/setup.log")"
check 'the timed-out container is removed by its exact ID' '0' "$(location_left create-timeout)"

location_run conflict
check 'a taken port is retried on another port' '0 2' \
  "$? $(wc -l <"${TEST_ROOT}/location-conflict/created" | tr -d ' ')"
check 'the container of the taken port is removed' '0' "$(location_left conflict)"

location_run stopped-ready
check 'a server that stops before it is ready fails the run' '1' "$?"
check 'its container is removed' '0' "$(location_left stopped-ready)"

location_run no-image
check 'a missing image fails before any container is created' '1 0' \
  "$? $(wc -l <"${TEST_ROOT}/location-no-image/created" | tr -d ' ')"

# Job control gives the runner its own process group, as a terminal does.
location_interrupt() {
  local mode="$1" runner_pid
  set -m
  location_run "${mode}" &
  runner_pid=$!
  set +m
  for _ in $(seq 1 100); do
    [[ "$(location_left "${mode}" 2>/dev/null)" == 1 ]] && break
    sleep 0.1
  done
  check "${mode}: a server that is not ready yet keeps the run waiting" '1' \
    "$(location_left "${mode}")"
  if [[ "${mode}" == runner-* ]]; then
    kill -TERM "$(cat "${TEST_ROOT}/location-${mode}/runner")"
    touch "${TEST_ROOT}/location-${mode}/ready"
  else
    kill -TERM -- "-${runner_pid}"
  fi
  wait "${runner_pid}" 2>/dev/null
  for _ in $(seq 1 100); do
    [[ "$(location_left "${mode}")" == 0 ]] && break
    sleep 0.1
  done
  check "${mode}: an interrupted start leaves no container" '0' "$(location_left "${mode}")"
}
location_interrupt group-ready
# Only the runner gets the signal, and the server becomes ready after it.
location_interrupt runner-ready

set -m
location_run group-creating &
runner_pid=$!
set +m
for _ in $(seq 1 100); do
  [[ -e "${TEST_ROOT}/location-group-creating/creating" ]] && break
  sleep 0.1
done
kill -TERM -- "-${runner_pid}"
wait "${runner_pid}" 2>/dev/null
sleep 2
check 'group-creating: the container was created after the signal' '1' \
  "$(wc -l <"${TEST_ROOT}/location-group-creating/created" | tr -d ' ')"
check 'group-creating: an interrupted start leaves no container' '0' \
  "$(location_left group-creating)"

if ((FAILED > 0)); then
  printf '%d check(s) failed\n' "${FAILED}" >&2
  exit 1
fi
printf 'all %d checks passed\n' "${PASS}"
