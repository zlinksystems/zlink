#!/usr/bin/env bash
set -e
# No test is excluded. sample_parity and layout_contract were once
# believed to fail on main; they pass, and both read only the source
# tree, so BUILD_SAMPLES=OFF above does not change their result.
parallel_args=()
if [[ "${ZLINK_SINGLE_WORKER}" == "true" ]]; then
  parallel_args=(--parallel 1)
fi

# Dispatch input linux_test_regex (framework-cpp.yml): repeat only the chosen
# tests until the first failure, instead of the PR test sets below.
if [[ -n "${ZLINK_CPP_TEST_REGEX:-}" ]]; then
  if [[ -n "${ZLINK_CPP_GTEST_FILTER:-}" ]]; then
    export GTEST_FILTER="${ZLINK_CPP_GTEST_FILTER}"
  fi
  # A filter that selects no case passes silently in GoogleTest 1.14, so one
  # verbose run must show every selected binary ran at least one case.
  log="$(mktemp)"
  ctest --preset linux-ninja-release "${parallel_args[@]}" \
    -R "${ZLINK_CPP_TEST_REGEX}" --output-on-failure -V > "${log}" 2>&1 \
    || { cat "${log}"; exit 1; }
  binaries="$(grep -c 'Test command:' "${log}" || true)"
  empty="$(grep -c '\[==========\] 0 tests from 0 test suites ran' "${log}" || true)"
  echo "selected ${binaries} ctest test(s); ${empty} ran no GoogleTest case"
  if [[ "${binaries}" -eq 0 || "${empty}" -ne 0 ]]; then
    cat "${log}"
    echo "linux_test_regex/linux_gtest_filter selected nothing to run" >&2
    exit 1
  fi
  ctest --preset linux-ninja-release "${parallel_args[@]}" \
    -R "${ZLINK_CPP_TEST_REGEX}" --output-on-failure \
    --repeat "until-fail:${ZLINK_CPP_TEST_REPEAT:-1}"
  exit 0
fi
# Every set runs even when an earlier one fails, so one failure does not hide the results of the rest.
failed=0
run_set() {
  ctest --preset linux-ninja-release "${parallel_args[@]}" --no-tests=error "$@" || failed=1
}

run_set -L '^(unit|contract)$'

# Tests labelled integration or extension that finish in seconds gate PRs too (#5865).
# The Redis ones use the Redis this job starts.
run_set -R '^(test_cpp_framework_parity_contract|test_cpp_framework_http_integration|test_cpp_framework_entry_spot_admission_burst|test_cpp_framework_stream_framework|test_cpp_framework_locations_redis|test_cpp_framework_locations_etcd|test_cpp_framework_locations_postgresql|test_cpp_framework_location_store_counters_redis|test_cpp_framework_location_store_counters_postgresql|test_cpp_framework_location_contention_redis|connector_perf_smoke|test_cpp_http_client|test_unreal_stream_connector|test_unreal_adapter_push)$'

# Nightly only (#5865): the Godot and Axmol engine e2e tests start the .NET
# sample server with a Docker Redis, and the connector package tests install
# into a clean consumer; each takes 17-36 s, too long for every PR.
if [[ "${ZLINK_CPP_NIGHTLY}" == "true" ]]; then
  run_set -R '^(test_godot_stream_connector|test_axmol_stream_connector|test_cpp_stream_connector_install_consumer|test_unreal_stream_connector_package_contract)$'
fi

exit "${failed}"
