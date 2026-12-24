#!/usr/bin/env bash
# Temporary branch: repeat one test, count failures instead of stopping at the first one.
set -uo pipefail
bin=$(find . -name test_cpp_framework_spot_relocation_single_execution -type f -perm -u+x | head -1)
[ -n "$bin" ] || { echo "test binary not found"; exit 2; }
fail=0; for i in $(seq 1 100); do timeout 120 "$bin" > run.log 2>&1 || { fail=$((fail+1)); echo "== run $i failed"; grep -a 'FAILED\|item 4\|Failure' run.log | head -8; }; done
echo "LOST0361 runs=100 failed=$fail"; [ $fail = 0 ]
