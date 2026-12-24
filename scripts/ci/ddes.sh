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
  echo "@@TEST $name rc=$rc $(grep -E '(Passed|Failed)!' "$log" | tr -s ' ')"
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
    build || exit 1
    sed -i 's/if unknown := sorted(ALONE.keys() - methods):/if unknown := []:/' scripts/ci/dotnet-test-parts.py
    filter='(FullyQualifiedName~Destroy|FullyQualifiedName~Teardown|FullyQualifiedName~Closing|FullyQualifiedName~ActorManager|FullyQualifiedName~EntrySpot|FullyQualifiedName~JoinCallback|FullyQualifiedName~Shutdown|FullyQualifiedName~ActorDestroyAcceptance|FullyQualifiedName~ActorHandlerActivation)&native!=true'
    bash scripts/ci/dotnet-test.sh "$FRAMEWORK_UNIT_TESTS" "$C" "$F" "$filter" 4 > "$RUNNER_TEMP/dds3-related.log" 2>&1 || bad=1
    rg='(Passed|Failed)!|^-- |^Discovered|^::error'
    grep -E "$rg" "$RUNNER_TEMP/dds3-related.log"
    if [ "$bad" != 0 ]; then
      grep -E -A16 'Error Message:|^ *Failed ' "$RUNNER_TEMP/dds3-related.log" | head -260
      tail -30 "$RUNNER_TEMP/dds3-related.log"
    fi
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
