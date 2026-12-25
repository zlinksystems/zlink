#!/usr/bin/env bash
set -u
root="$(cd ../../.. && pwd)"
[ "-" = - ] || export GTEST_FILTER='-'
once() {
  cmake --build --preset linux-ninja-release --parallel "${BUILD_PARALLEL:-2}" --target zlink_cpp_framework_tests zlink_cpp_framework_allocation_tests zlink_cpp_framework_mesh_node_vertical_test test_cpp_framework_actor_queue_cancel_reply_conversion_failure test_cpp_framework_instance_spot_activation > "$RUNNER_TEMP/b.log" 2>&1; b=$?
  r=-; if [ $b = 0 ]; then ctest --preset linux-ninja-release -R 'test_cpp_framework_(ckrevert_|actor_join_shutdown|actor_gateway|actor_queue_cancel_reply_conversion_failure|actor_left_|maintenance_failure|bound_session_close_|instance_spot_activation|session_bound_policy|duplicate_bind_policy|unbound_)' --no-tests=error --output-on-failure -V > "$RUNNER_TEMP/t.log" 2>&1; r=$?; fi
  [ $b = 0 ] || grep -E 'error|FAILED' "$RUNNER_TEMP/b.log" | head -20
  [ $b = 0 ] && { grep -E 'Failure$|FAILED|PASSED|OUT: |closed=|relocated=|Expected|Actual|did not|Which is|what\(\)|rror:|C\+\+ exception|thrown in' "$RUNNER_TEMP/t.log" | head -80; grep -E 'Test +#[0-9]+:|tests passed|\((Failed|SEGFAULT|Timeout|Not Run|Subprocess aborted)\)' "$RUNNER_TEMP/t.log" | tail -60; }
  echo "REVERT $1 build=$b test=$r"
}
once 0
for p in $(ls "$root"/.github/reverts/*.patch); do
  n=$(basename $p .patch); (cd "$root" && patch -p1 --no-backup-if-mismatch < $p) || { echo "REVERT $n does not apply"; continue; }
  once $n; (cd "$root" && patch -R -p1 --no-backup-if-mismatch < $p > /dev/null)
done
