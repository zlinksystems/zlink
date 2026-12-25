#!/usr/bin/env bash
set -u
root="$(cd ../../.. && pwd)"
[ "-" = - ] || export GTEST_FILTER='-'
once() {
  cmake --build --preset linux-ninja-release --parallel "${BUILD_PARALLEL:-2}" --target zlink_cpp_framework_tests zlink_cpp_framework_allocation_tests test_cpp_framework_manual_ingress_wait test_cpp_framework_client_receive_pressure test_cpp_framework_receive_allocations test_cpp_framework_idle_receive_cost test_cpp_framework_receive_record test_cpp_framework_receive_role_completion test_cpp_framework_receive_role_handoff test_cpp_framework_mailbox_owner_dispatch test_cpp_framework_request_native_counts test_cpp_framework_request_call_allocations test_cpp_framework_operation_registry zlink_cpp_framework_mesh_node_vertical_test test_cpp_framework_raw_route_port_contract test_cpp_framework_close_failure > "$RUNNER_TEMP/b.log" 2>&1; b=$?
  r=-; if [ $b = 0 ]; then ctest --preset linux-ninja-release -R '^test_cpp_framework_(manual_ingress_wait|client_receive_pressure|receive_allocations|idle_receive_cost|receive_record|receive_role_completion|receive_role_handoff|mailbox_owner_dispatch|request_native_counts|request_call_allocations|app_host.*|message_flow.*|.*shutdown.*|host_lifecycle.*|durable_head_supply|execution_dispatch_observation|listener_identity|channel_messaging.*|client_server_.*|application_job_queue.*|raw_route_port_contract|close_failure_.*)$' --no-tests=error --output-on-failure -V > "$RUNNER_TEMP/t.log" 2>&1; r=$?; fi
  [ $b = 0 ] || grep -E 'error|FAILED' "$RUNNER_TEMP/b.log" | head -20
  [ $b = 0 ] && { grep -E 'Failure$|FAILED|PASSED|OUT: |closed=|relocated=|Expected|Actual|did not|Which is|what\(\)|rror:|C\+\+ exception|thrown in' "$RUNNER_TEMP/t.log" | head -80; grep -E 'Test +#[0-9]+:|tests passed|\((Failed|SEGFAULT|Timeout|Not Run|Subprocess aborted)\)' "$RUNNER_TEMP/t.log" | tail -60; }
  echo "REVERT $1 build=$b test=$r"
}
once 0
for p in $(ls "$root"/.github/reverts/*.patch); do
  n=$(basename $p .patch); (cd "$root" && patch -p1 --no-backup-if-mismatch < $p) || { echo "REVERT $n does not apply"; continue; }
  once $n; (cd "$root" && patch -R -p1 --no-backup-if-mismatch < $p > /dev/null)
done
