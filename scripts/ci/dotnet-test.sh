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
results="${RUNNER_TEMP:-/tmp}/zlink-test-results/$(basename "${project%.csproj}")-${configuration}-${framework}"
rm -rf "$results"; mkdir -p "$results"

# A filter that matches no test otherwise exits 0, so a renamed trait would empty a step unnoticed.
runsettings_args=(-- RunConfiguration.TreatNoTestsAsError=true)
if [[ "${ZLINK_SINGLE_WORKER:-false}" == "true" ]]; then
  runsettings_args+=(RunConfiguration.MaxCpuCount=1 xUnit.ParallelizeTestCollections=false)
fi

filter_args=()
if [[ -n "$filter" ]]; then
  filter_args=(--filter "$filter")
fi

dotnet test "$project" -c "$configuration" -f "$framework" --no-build \
  --logger "trx;LogFileName=test.trx" --results-directory "$results" \
  --blame-hang --blame-hang-timeout 10m --blame-hang-dump-type full \
  ${filter_args[@]+"${filter_args[@]}"} \
  "${runsettings_args[@]}"
