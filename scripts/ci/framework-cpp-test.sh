#!/usr/bin/env bash
set -u
root="$(cd ../../.. && pwd)"
[ "-" = - ] || export GTEST_FILTER='-'
once() {
  cmake --build --preset linux-ninja-release --parallel "${BUILD_PARALLEL:-2}" --target zlink_cpp_framework_tests zlink_cpp_framework_allocation_tests test_cpp_framework_target_contract test_cpp_framework_m6c_runtime > "$RUNNER_TEMP/b.log" 2>&1; b=$?
  r=-; if [ $b = 0 ]; then ctest --preset linux-ninja-release -R '^test_cpp_framework_(spot_relocation_single_execution|relocation_seal_contract|relocation_publish_receive|spot_subscribe|claim_dispatch_cost|target_contract|execution|spot_timer_generation|authority_aggregate_relocation|relocation_completion|relocation_missing_source|instance_spot_relocation|application_signaled_relocation|spot_host_relocation|actor_join_relocation_policy|yield_resume_admission|relocation_envelope_golden|m6c_runtime|m6c_source_settlement_stop_deadline|m6c_session_relocation_lost_seal|relocated_actor_shutdown|relocated_aggregate_shutdown)$' --no-tests=error --output-on-failure -V > "$RUNNER_TEMP/t.log" 2>&1; r=$?; fi
  [ $b = 0 ] || grep -E 'error|FAILED' "$RUNNER_TEMP/b.log" | head -20
  [ $b = 0 ] && { grep -E 'Failure$|FAILED|PASSED|OUT: |closed=|relocated=|Expected|Actual|did not|Which is|what\(\)|rror:|C\+\+ exception|thrown in' "$RUNNER_TEMP/t.log" | head -80; grep -E 'Test +#[0-9]+:|tests passed|\((Failed|SEGFAULT|Timeout|Not Run|Subprocess aborted)\)' "$RUNNER_TEMP/t.log" | tail -60; }
  echo "REVERT $1 build=$b test=$r"
}
once 0
for p in $(ls "$root"/.github/reverts/*.patch); do
  n=$(basename $p .patch); (cd "$root" && patch -p1 --no-backup-if-mismatch < $p) || { echo "REVERT $n does not apply"; continue; }
  once $n; (cd "$root" && patch -R -p1 --no-backup-if-mismatch < $p > /dev/null)
done
