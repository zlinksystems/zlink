#!/usr/bin/env bash
# Runs the Framework Java tests one CI machine is responsible for.
#   framework-java-test.sh <platform> [group]         run the group's test tasks (default: all)
#   framework-java-test.sh --plan <platform> [group]  print the workflow steps the group needs
#   framework-java-test.sh --tasks <platform> [group] print "<group> <task>" for the test tasks of the
#                                                     group (default: of every group in the layout)
# It also runs with the bash 3.2 of macOS: no mapfile, no associative arrays.
set -eo pipefail

core_test=:zlink-framework-core:test

# Every test task of a platform.
test_tasks() {
  cat <<'EOF_TASKS'
:zlink-framework-core:test
:zlink-framework-core:integrationTest
:zlink-framework-kotlin:test
:zlink-framework-spring-boot-starter:test
:zlink-framework-spring-boot-starter:integrationTest
:zlink-framework-locations-redis:test
:zlink-framework-locations-etcd:test
:zlink-framework-locations-postgresql:test
:zlink-framework-locations-etcd:contractTest
:zlink-framework-testkit:test
:zlink-framework-testkit:contractTest
:zlink-framework-testkit:fakeBackendTest
:zlink-framework-core:contractTest
:zlink-framework-kotlin:contractTest
:zlink-framework-kotlin:integrationTest
:zlink-framework-locations-etcd:integrationTest
:zlink-framework-provider-abstractions:contractTest
:zlink-framework-codec-protobuf:test
:zlink-framework-codec-msgpack:test
:zlink-http-client:test
:zlink-http-client-kotlin:test
EOF_TASKS
  if [[ "${platform}" != win-* ]]; then
    echo :zlink-stream-connector:test
  fi
}

# The only place that assigns work to CI machines: platform, group, then what the group runs.
#   core:<i>   shard i of the core test task; the shard count is the platform's number of core
#              entries (the class rule is in framework/languages/java/build.gradle.kts)
#   :<task>    that Gradle task
#   rest       every task no group of the platform names
#   checks, contracts, samples, save-cache   workflow steps other than the test tasks
# The group "all" is not listed: it is everything of the platform on one machine.
# Balanced with the times of run 51404105041 in seconds (Linux / Windows): core shards
# 113, 135, 57 / 146, 174; core integrationTest 47 / 46; Spring integrationTest 123 / 4;
# contracts 159 / none; samples 59 / 91; the Node packages of the stream connector test 69 / none.
# Only a full run has linux-arm64 and macos-arm64. One machine each: run 51395828739 took 16 and 19 minutes,
# with every repeated test once.
layout() {
  cat <<'EOF_LAYOUT'
linux-x64 a core:0 :zlink-framework-spring-boot-starter:integrationTest checks samples
linux-x64 b core:1 :zlink-framework-core:integrationTest rest save-cache
linux-x64 c core:2 :zlink-framework-spring-boot-starter:test :zlink-stream-connector:test contracts
win-x64   a core:0 rest save-cache
win-x64   b core:1 :zlink-framework-core:integrationTest :zlink-framework-spring-boot-starter:test samples checks
linux-arm64 a core:0 rest
macos-arm64 a core:0 rest
EOF_LAYOUT
}

# Sets tasks, steps and shard for ${platform} and ${group}.
select_group() {
  local row_platform row_group items item task shard_count=0 found=false rest=false named=" "
  tasks=()
  steps=" "
  shard=""
  while read -r row_platform row_group items; do
    [[ "${row_platform}" == "${platform}" ]] || continue
    for item in ${items}; do
      case "${item}" in
        core:*) shard_count=$((shard_count + 1)) ;;
        :*) named+="${item} " ;;
      esac
      [[ "${group}" == "${row_group}" || "${group}" == all ]] || continue
      found=true
      case "${item}" in
        core:*) shard="${item#core:}"; tasks+=("${core_test}") ;;
        rest) rest=true ;;
        :*) tasks+=("${item}") ;;
        *) steps+="${item} " ;;
      esac
    done
  done < <(layout)
  if [[ "${found}" != true ]]; then
    echo "unknown Framework Java test group: '${platform}' '${group}'" >&2
    exit 2
  fi
  if [[ "${group}" == all ]]; then
    # shellcheck disable=SC2207 # Task names have no spaces or wildcards.
    tasks=($(test_tasks))
    shard=""
  elif [[ "${rest}" == true ]]; then
    while read -r task; do
      if [[ "${task}" != "${core_test}" && "${named}" != *" ${task} "* ]]; then
        tasks+=("${task}")
      fi
    done < <(test_tasks)
  fi
  if [[ -n "${shard}" ]]; then
    shard="${shard}/${shard_count}"
  fi
  # Services only some test tasks use. Every group runs core tests, which use Redis and the UDP
  # issuer, so the workflow prepares those on every machine that can have them. The macOS and Windows
  # machines have no Docker, so the tests that need Redis or PostgreSQL skip there.
  for task in "${tasks[@]}"; do
    case "${platform} ${task}" in
      *" :zlink-stream-connector:test") steps+="node " ;;
      linux-*" :zlink-framework-locations-postgresql:test" | linux-*" :zlink-framework-kotlin:contractTest") steps+="postgres " ;;
    esac
  done
}

mode=run
if [[ "${1}" == --* ]]; then
  mode="${1#--}"
  shift
fi
platform="${1}"

if [[ "${mode}" == tasks ]]; then
  for group in ${2:-$(layout | awk -v platform="${platform}" '$1 == platform { print $2 }')}; do
    select_group
    printf "${group} %s\n" "${tasks[@]}"
  done
  exit 0
fi

group="${2:-all}"
select_group

case "${mode}" in
  run) ;;
  plan)
    echo "shard=${shard}"
    for step in checks contracts samples node postgres save-cache; do
      if [[ "${steps}" == *" ${step} "* ]]; then echo "${step}=true"; else echo "${step}=false"; fi
    done
    exit 0
    ;;
  *)
    echo "unknown mode: --${mode}" >&2
    exit 2
    ;;
esac

worker_count=$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN) # macOS has no nproc.
if [[ "${ZLINK_SINGLE_WORKER}" == "true" ]]; then
  worker_count=1
fi
gradle_args=(--no-daemon --max-workers="${worker_count}" -Pzlink.includeSamples=false)
if [[ -n "${shard}" ]]; then
  gradle_args+=("-Pzlink.testShard=${shard}")
fi
if [[ "${platform}" == linux-* ]]; then
  export ZLINK_REQUIRE_PG=1
fi
# --continue: a failing task must not hide the results of the others. The longest test takes about a minute, so
# ten minutes without a test event are a hang.
status=0
bash "${GITHUB_WORKSPACE}/scripts/ci/gradle-test-watchdog.sh" 600 \
  "${RUNNER_TEMP}/framework-java-thread-dumps/${platform}" \
  ./gradlew "${gradle_args[@]}" --continue "${tasks[@]}" || status=$?
# A task has results only when it compiled and got everything it downloads, so the Gradle home is
# complete once every task has some, also when a test failed.
ran_all=true
for task in "${tasks[@]}"; do
  IFS=: read -r _ module name <<<"${task}"
  compgen -G "${module}/build/test-results/${name}/*.xml" > /dev/null || ran_all=false
done
echo "ran-all=${ran_all}" >> "${GITHUB_OUTPUT:-/dev/null}"
exit "${status}"
