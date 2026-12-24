#!/usr/bin/env bash
set -euo pipefail
git apply "scripts/ci/dds3-lifecycle-$ARG.patch"
dotnet build "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly
rc=0
dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --logger 'console;verbosity=normal' --filter 'FullyQualifiedName~Host_pair_releases_both_apps|FullyQualifiedName~An_authority_that_stays_Ready_ends_with_the_call_deadline' -- RunConfiguration.TreatNoTestsAsError=true > "$RUNNER_TEMP/check.log" 2>&1 || rc=$?
grep -E -A12 '^ *Failed |^ *Passed Zlink|^Total tests:|^ *Passed:|^ *Failed:|^ *Skipped:' "$RUNNER_TEMP/check.log" || true
echo "@@FIXTURE $ARG rc=$rc"
if [[ "$ARG" == original ]]; then
  test "$rc" = 1
  test "$(grep -c '^ *Failed Zlink' "$RUNNER_TEMP/check.log")" = 3
else
  exit "$rc"
fi
