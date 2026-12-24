#!/usr/bin/env bash
# Temporary: repeats two named tests and prints how often each failed.
set +e -uo pipefail
dotnet build "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly || { echo "@@BUILD_FAIL"; exit 1; }
rep() { # rounds label filter
  local ok=0 bad=0 log
  for i in $(seq 1 "$1"); do log="$RUNNER_TEMP/$2-$i.log"
    if timeout -k 20 3m dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --filter "$3" -- RunConfiguration.TreatNoTestsAsError=true > "$log" 2>&1; then ok=$((ok+1))
    else bad=$((bad+1)); [ $bad -le 2 ] && grep -E -A14 '^ +Failed |Error Message:' "$log" | head -30; fi; done
  echo "@@REP $2 ok=$ok fail=$bad | $(grep -E '(Passed|Failed)!' "$log" | tr -s ' ')"
}
rep 10 handover 'FullyQualifiedName~ActorCreateCompletion_AfterHandoverTimeout_ReplaysOnCurrentRoute'
rep 40 retiring 'FullyQualifiedName~ClientServerChannelRuntimeTests.RetiringServerTargetProjectsDraining'
