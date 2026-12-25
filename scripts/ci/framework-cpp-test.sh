#!/usr/bin/env bash
set -u
root="$(cd ../../.. && pwd)"
[ "D:/t/jobs/zlink/test/proto1091/reverts-bundled" = - ] || export GTEST_FILTER='D:/t/jobs/zlink/test/proto1091/reverts-bundled'
once() {
  cmake --build --preset linux-ninja-release --parallel "${BUILD_PARALLEL:-2}" --target zlink_cpp_framework_tests zlink_cpp_framework_allocation_tests test_cpp_framework_m6a_runtime test_cpp_framework_m6b_runtime test_cpp_framework_target_contract test_cpp_framework_contract_headers zlink_cpp_framework_mesh_node_vertical_test > "$RUNNER_TEMP/b.log" 2>&1; b=$?
  r=-; if [ $b = 0 ]; then ctest --preset linux-ninja-release -R '^test_cpp_framework_(actor_protobuf_content_type|execution.*|actor_gateway.*|actor_header_allocations|actor_ref.*|actor_client.*|.*join.*|m6[abc]_.*|stream_(framework|typed_reply|core_path|batch).*|.*session.*|sync_submit|message_flow|route_payload_relay|typed_json|route_mesh_placement_conformance|target_contract|contract_headers|spot_close_conformance.*|source_id_spot_maintenance)$' --no-tests=error --output-on-failure -V > "$RUNNER_TEMP/t.log" 2>&1; r=$?; fi
  [ $b = 0 ] || grep -E 'error|FAILED' "$RUNNER_TEMP/b.log" | head -20
  [ $b = 0 ] && { grep -E 'Failure$|FAILED|PASSED|OUT: |closed=|relocated=|Expected|Actual|did not|Which is|what\(\)|rror:|C\+\+ exception|thrown in' "$RUNNER_TEMP/t.log" | head -80; grep -E 'Test +#[0-9]+:|tests passed|\((Failed|SEGFAULT|Timeout|Not Run|Subprocess aborted)\)' "$RUNNER_TEMP/t.log" | tail -60; }
  echo "REVERT $1 build=$b test=$r"
}
once 0
for p in $(ls "$root"/.github/reverts/*.patch); do
  n=$(basename $p .patch); (cd "$root" && patch -p1 --no-backup-if-mismatch < $p) || { echo "REVERT $n does not apply"; continue; }
  once $n; (cd "$root" && patch -R -p1 --no-backup-if-mismatch < $p > /dev/null)
done
