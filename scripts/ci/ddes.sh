#!/usr/bin/env bash
set -uo pipefail
new='FullyQualifiedName~ActorDestroyAcceptanceTests|FullyQualifiedName~ActorRemoteDestroyAcceptanceTests'
build() {
  dotnet build "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly
}
run() {
  local name="$1" filter="$2" rc=0 log="$RUNNER_TEMP/dds3-$1.log"
  dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --filter "$filter" \
    --logger 'console;verbosity=normal' --blame-hang --blame-hang-timeout 2m \
    -- RunConfiguration.TreatNoTestsAsError=true > "$log" 2>&1 || rc=$?
  echo "@@TEST $name rc=$rc $(grep -E 'Total tests:|^Passed:|^Failed:|^Skipped:|^(Passed|Failed)!' "$log" | tr -s ' ' | tr '\n' ' ')"
  if [ "$rc" != 0 ]; then
    grep -E -A16 '^ *Failed |Error Message:' "$log" | head -160
    tail -15 "$log"
  fi
  return "$rc"
}
bad=0
case "$PART" in
  repeat)
    build || exit 1
    passed=0
    for ((i = 1; i <= ARG; i++)); do
      if run "round-$i" "$new"; then ((passed+=1)); else bad=1; fi
    done
    echo "@@REPEAT $passed/$ARG"
    ;;
  related)
case "$ARG" in
  unit) project="$FRAMEWORK_UNIT_TESTS" ;;
  redis) project="$REDIS_LOCATION_TESTS" ;;
  contract) project="$FRAMEWORK_CONTRACT_TESTS" ;;
  connector) project="$STREAM_CONNECTOR_TESTS" ;;
  sample) project=framework/languages/dotnet/tests/Zlink.Framework.SampleRegressionTests/Zlink.Framework.SampleRegressionTests.csproj ;;
esac
dotnet restore "$project" -v q
dotnet build "$project" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly || exit 1
filter=$(python3 - "$(dirname "$project")" <<'PY'
from pathlib import Path
import re
import sys
keywords = 'Destroy|Teardown|Closing|ActorManager|EntrySpot|JoinCallback|Shutdown'
names = set(keywords.split('|'))
for path in Path(sys.argv[1]).rglob('*.cs'):
    if {'bin', 'obj'} & set(path.relative_to(sys.argv[1]).parts):
        continue
    content = path.read_text(encoding='utf-8-sig')
    if re.search(keywords, content, re.I):
        names.update(re.findall(r'\bclass\s+([A-Za-z_]\w*)', content))
print('|'.join('FullyQualifiedName~' + name for name in sorted(names)))
PY
)
log="$RUNNER_TEMP/dds3-$ARG.log"
echo "@@FILTER $ARG $C ${#filter} characters"
rc=0
bash scripts/ci/dotnet-test.sh "$project" "$C" "$F" "$filter" > "$log" 2>&1 || rc=$?
grep -E '(Passed|Failed)!|^-- |^Discovered|^::error' "$log" || true
if [[ "$rc" != 0 ]]; then
  grep -E -A16 'Error Message:|^ *Failed ' "$log" | head -260 || true
  tail -30 "$log"
fi
echo "@@RELATED $ARG $C rc=$rc"
exit "$rc"

    ;;
  revert)
    for name in $ARG; do
      case "$name" in
        queue) method=Destroy_callers_share_the_accepted_result ;;
        shutdown) method=Destroy_acceptance_and_runtime_invalidation_are_ordered ;;
        create) method=Create_in_the_destroy_turn_uses_the_Closing_result ;;
        retention) method=A_completed_destroy_does_not_retain_additional_turns ;;
      esac
      patch="scripts/ci/dds3-$name.patch"
      git apply "$patch" || exit 1
      if ! build; then
        echo "@@REVERT $name build-failed"
        bad=1
      elif run "$name" "FullyQualifiedName~$method"; then
        echo "@@REVERT $name not-detected"
        bad=1
      else
        echo "@@REVERT $name detected"
      fi
      git apply -R "$patch" || exit 1
    done
    ;;
esac
exit "$bad"
