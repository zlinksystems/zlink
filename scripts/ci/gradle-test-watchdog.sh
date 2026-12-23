#!/usr/bin/env bash
# gradle-test-watchdog.sh <quiet-seconds> <output-directory> <command...>
#
# Runs a Gradle command in the Gradle root and returns its status. The test processes are stuck when, for
# <quiet-seconds>, they stay the same ones and none of them logs a test event (gradle/test-events). Then their
# unfinished tests and thread dumps go to the output and to <output-directory>, and they are ended, so the test
# task fails instead of waiting for the job limit.
set -uo pipefail

if [[ $# -lt 3 || ! "$1" =~ ^[1-9][0-9]*$ ]]; then
  echo "Usage: $0 <quiet-seconds> <output-directory> <command...>" >&2
  exit 2
fi
quiet=$1
output_dir=$2
shift 2

# Process IDs as the JVM sees them. On Windows those are not Git Bash process IDs.
test_processes() { jps -l | tr -d '\r' | awk '$2 ~ /GradleWorkerMain$/ { print $1 }' | sort; }
if [[ "${OS:-}" == Windows_NT ]]; then
  end_process() { taskkill //F //PID "$1"; }
else
  end_process() { kill -KILL "$1"; }
fi

# Prints "<start time> <display name> <unique ID>" of every test that started and did not end.
unfinished_tests() {
  awk -F'\t' '
    $2 == "STARTED" { open[$3] = $1 "  " $4 "  " $3 }
    $2 == "ENDED" { delete open[$3] }
    END { for (id in open) print open[id] }' "$@" | sort
}

watch() {
  local processes state previous="" since pid
  since=$(date +%s)
  while sleep "$((quiet < 10 ? 1 : 10))"; do
    processes=$(test_processes)
    state="${processes} $(wc -c */build/test-events/*/*.log 2>/dev/null)"
    if [[ -z "${processes}" || "${state}" != "${previous}" ]]; then
      previous=${state}
      since=$(date +%s)
      continue
    fi
    (($(date +%s) - since >= quiet)) || continue
    mkdir -p "${output_dir}"
    for pid in ${processes}; do
      {
        echo "STUCK: test process ${pid}, no test event for ${quiet} seconds"
        echo "Unfinished tests, the last one started last (none: it hangs before or after its tests):"
        unfinished_tests */build/test-events/*/"${pid}.log" 2>/dev/null
        perl -e 'alarm 60; exec @ARGV' jstack -l "${pid}"
      } 2>&1 | tee "${output_dir}/${pid}.txt"
      end_process "${pid}"
    done
  done
}

watch &
watcher=$!
trap 'kill "${watcher}" 2>/dev/null' EXIT
"$@"
