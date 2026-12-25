#!/usr/bin/env bash
set -u
root="$(cd ../../.. && pwd)"
[ "-" = - ] || export GTEST_FILTER='-'
once() {
  cmake --build --preset linux-ninja-release --parallel "${BUILD_PARALLEL:-2}" --target revert_all zlink_cpp_framework_tests zlink_cpp_framework_allocation_tests test_cpp_framework_close_failure test_cpp_framework_m6a_runtime test_cpp_framework_m6b_runtime test_cpp_framework_target_contract test_cpp_framework_request_native_counts test_cpp_framework_request_call_allocations test_cpp_framework_instance_spot_activation zlink_cpp_framework_mesh_node_vertical_test test_cpp_framework_receive_record test_cpp_framework_send_allocations test_cpp_framework_execution > "$RUNNER_TEMP/b.log" 2>&1; b=$?
  r=-; if [ $b = 0 ]; then ctest --preset linux-ninja-release -R '^revert_all$|test_cpp_framework_(send_allocations|execution$|actor_late_result|activation_admission|authority_aggregate|entry_spot_admission|instance_spot_relocation|location_aggregate|mesh_shutdown_seal|relocation_publish|relocation_completion|spot_admission|spot_host|store_record)|test_cpp_framework_(location_runtime|host_lifecycle|host_startup_failure|startup_|opaque_store|optional_location_store|store_location_resolvers|client_server|channel_no_eligible_member|close_failure|dispatch_failure_flow|admission_queue|instance_spot_activation|m6a|m6b|m6c|mesh_node_vertical|metric_provider|request_call_allocations|request_native_counts|route_mesh_placement|route_payload_ownership|session_seal_relay|spot_close|spot_relocation|spot_subscribe|spotwide|actor_join|actor_gateway_session|actor_maintenance|target_contract|ended_route_claim|service_wire|liveness|receive_record|standby|owner_rejection|r6_join|actor_join|manual_source|shared_infra|mesh_selected|discarded_authority|owner_token_release_wait|location_store_format|location_store_legacy|in_memory_location_store|location_lifecycle|mesh_node_renew)|zlink_cpp_framework_mesh_node_vertical_test' --no-tests=error --output-on-failure -V > "$RUNNER_TEMP/t.log" 2>&1; r=$?; fi
  [ $b = 0 ] || grep -E 'error|FAILED' "$RUNNER_TEMP/b.log" | head -20
  [ $b = 0 ] && { grep -E 'Failure$|FAILED|PASSED|OUT: |closed=|relocated=|Expected|Actual|did not|Which is|what\(\)|rror:|C\+\+ exception|thrown in' "$RUNNER_TEMP/t.log" | head -80; grep -E 'Test +#[0-9]+:|tests passed|\((Failed|SEGFAULT|Timeout|Not Run|Subprocess aborted)\)' "$RUNNER_TEMP/t.log" | tail -60; }
  echo "REVERT $1 build=$b test=$r"
}
once 0
for p in $(ls "$root"/.github/reverts/*.patch); do
  n=$(basename $p .patch); (cd "$root" && patch -p1 --no-backup-if-mismatch < $p) || { echo "REVERT $n does not apply"; continue; }
  once $n; (cd "$root" && patch -R -p1 --no-backup-if-mismatch < $p > /dev/null)
done
