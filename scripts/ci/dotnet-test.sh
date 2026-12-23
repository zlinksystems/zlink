#!/usr/bin/env bash
# Runs `dotnet test` for one project/configuration/framework once. A failed
# test fails the job: CI does not rerun failed tests, because one failure is a
# defect to fix, not noise to retry away.
# A test that runs longer than the hang limit is dumped and aborted, so a hang
# fails the job with a dump in the uploaded results instead of running until
# the job is cancelled.
set -euo pipefail

project="$1"; configuration="$2"; framework="$3"
filter="${4:-}"
# With more than one part the test classes are spread over that many processes. One processor
# stays free: three processes on the three-core macOS runner collected garbage so often that
# the allocation tests found no window without a collection.
processors="$(python3 -c 'import os; print(os.cpu_count() or 1, end="")')"
parts="$(( ${5:-1} < processors ? ${5:-1} : processors - 1 ))"
results="${RUNNER_TEMP:-/tmp}/zlink-test-results/$(basename "${project%.csproj}")-${configuration}-${framework}"
rm -rf "$results"; mkdir -p "$results"

# A filter that matches no test otherwise exits 0, so a renamed trait would empty a step unnoticed.
runsettings_args=(-- RunConfiguration.TreatNoTestsAsError=true)
if [[ "${ZLINK_SINGLE_WORKER:-false}" == "true" ]]; then
  runsettings_args+=(RunConfiguration.MaxCpuCount=1 xUnit.ParallelizeTestCollections=false)
fi

run_tests() {
  local filter="$1" results="$2" filter_args=()
  if [[ -n "$filter" ]]; then
    filter_args=(--filter "$filter")
  fi
  dotnet test "$project" -c "$configuration" -f "$framework" --no-build \
    --logger "trx;LogFileName=test.trx" --results-directory "$results" \
    --blame-hang --blame-hang-timeout 10m --blame-hang-dump-type full \
    ${filter_args[@]+"${filter_args[@]}"} \
    "${runsettings_args[@]}"
}

if [[ "$parts" -le 1 || "${ZLINK_SINGLE_WORKER:-false}" == "true" ]]; then
  run_tests "$filter" "$results"
  exit
fi

# Most of the test time is waiting, so several processes share one machine well. Each has
# its own process-wide state (metrics, GC, thread pool), which one process could not share.
dotnet test "$project" -c "$configuration" -f "$framework" --no-build --list-tests \
  --filter "$filter" > "$results/listed.txt" || { cat "$results/listed.txt"; exit 1; }
python3 scripts/ci/dotnet-test-parts.py plan "$results" "$parts" "$filter"

pids=()
for ((part = 1; part <= parts; part++)); do
  run_tests "$(<"$results/filter-$part")" "$results/part-$part" > "$results/part-$part.log" 2>&1 &
  pids+=("$!")
done
status=0
for ((part = 1; part <= parts; part++)); do
  wait "${pids[part - 1]}" || status=1
  echo "-- part $part of $parts, finished by ${SECONDS}s"
  cat "$results/part-$part.log"
done
echo "-- tests with an upper time bound, alone"
run_tests "$(<"$results/filter-alone")" "$results/part-alone" || status=1
python3 scripts/ci/dotnet-test-parts.py verify "$results" "$parts" || status=1
exit "$status"
