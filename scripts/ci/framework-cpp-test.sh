#!/usr/bin/env bash
set -u
root="$(cd ../../.. && pwd)"; export GTEST_FILTER='CppFrameworkFanoutSubscription.EventAboveReceiveHwmArrivesAfterUnreadEvent'
round() {
  pids=(); for i in $(seq $((0 * $(nproc)))); do (while :; do :; done) & pids+=($!); done
  bad=0; for i in $(seq 20); do ctest --preset linux-ninja-release -R '^test_cpp_framework_fanout_subscription$' --no-tests=error --output-on-failure -V > "$RUNNER_TEMP/t.log" 2>&1 || { bad=$((bad + 1)); echo "--- $1 round $i"; grep -E 'Failure$|FAILED|application failed|Expected|Which is|Actual|Timeout|SegFault' "$RUNNER_TEMP/t.log" | head -12; }; [ $i = 1 ] && grep -E 'RUN  |tests ran|PASSED' "$RUNNER_TEMP/t.log" | head -20; done
  [ ${#pids[@]} -gt 0 ] && { kill "${pids[@]}"; wait "${pids[@]}" 2>/dev/null; }; echo "LOAD $1 $bad failed of 20, cores $(nproc)"
}
round fixed
if [ -f "$root/.github/reverts/1.patch" ]; then
  (cd "$root" && patch -p1 --no-backup-if-mismatch < .github/reverts/1.patch) && cmake --build --preset linux-ninja-release --parallel "${BUILD_PARALLEL:-2}" --target zlink_cpp_framework_tests > "$RUNNER_TEMP/b.log" 2>&1 && round reverted || echo "LOAD reverted did not build"
fi
