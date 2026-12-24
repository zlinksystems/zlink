#!/usr/bin/env bash
# Temporary runner script of this job. PART selects one group; ARG is its parameter.
set +e -uo pipefail
bad=0
new='FullyQualifiedName~ActorDestroyAcceptance'
build() { dotnet build "${1:-$FRAMEWORK_UNIT_TESTS}" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly; }
show() { # log
  grep -E '^ *Failed [A-Za-z]' "$1" | sort | uniq -c | head -60
  grep -E -A22 'Error Message:' "$1" | grep -vE '^ *at (System|Xunit)\.|^--- End' | cut -c1-400 | head -${2:-260}
}
run() { # label filter [project]
  local log="$RUNNER_TEMP/$1.log" rc=0 t0=$SECONDS
  dotnet test "${3:-$FRAMEWORK_UNIT_TESTS}" -c "$C" -f "$F" --no-build --filter "$2" --logger "console;verbosity=normal" --blame-hang --blame-hang-timeout 4m \
    -- RunConfiguration.TreatNoTestsAsError=true > "$log" 2>&1 || rc=$?
  echo "@@CELL $1 $C $PART/$ARG rc=$rc $((SECONDS-t0))s | $(grep -E '(Passed|Failed)!' "$log" | tr -s ' ')"
  [ "$rc" = 0 ] || { show "$log" "${LINES_MAX:-260}"; grep -A3 -iE 'hang|active test|aborted' "$log" | head -20; }
  return "$rc"
}
case "$PART" in
  probe)
    export PROBE_OUT="$RUNNER_TEMP/probe.txt"
    [ "$ARG" != actor-first ] || git apply scripts/ci/ddes-actor-first.patch || exit 1
    build || exit 1
    for i in 1 2 3; do : > "$PROBE_OUT"; run "probe-$i" 'FullyQualifiedName~Joined_callback_runs' || bad=1; sed "s/^/$i /" "$PROBE_OUT"; done ;;
  new) build || exit 1; run new "$new" || bad=1 ;;
  related)
    build || exit 1
    # The splitter demands the whole project; this group is only a part of it.
    sed -i 's/if unknown := sorted(ALONE.keys() - methods):/if unknown := []:/' scripts/ci/dotnet-test-parts.py
    bash scripts/ci/dotnet-test.sh "$FRAMEWORK_UNIT_TESTS" "$C" "$F" \
      '(FullyQualifiedName~Actor|FullyQualifiedName~Destroy|FullyQualifiedName~EntrySpot|FullyQualifiedName~Lifecycle|FullyQualifiedName~Spot|FullyQualifiedName~Binding|FullyQualifiedName~Session)&native!=true' 4 \
      > "$RUNNER_TEMP/related.log" 2>&1 || bad=1
    grep -E '(Passed|Failed)!|^-- |^Discovered|^::error' "$RUNNER_TEMP/related.log" | tr -s ' '
    [ "$bad" = 0 ] || { show "$RUNNER_TEMP/related.log" 500; tail -30 "$RUNNER_TEMP/related.log"; } ;;
  redis)
    build "$REDIS_LOCATION_TESTS" || exit 1
    # The same command as the step of the regular workflow.
    bash scripts/ci/dotnet-test.sh "$REDIS_LOCATION_TESTS" "$C" "$F" > "$RUNNER_TEMP/redis.log" 2>&1 || bad=1
    grep -E '(Passed|Failed)!' "$RUNNER_TEMP/redis.log"
    [ "$bad" = 0 ] || show "$RUNNER_TEMP/redis.log" ;;
  repeat)
    build || exit 1
    passed=0
    for ((i = 1; i <= ${ARG:-50}; i++)); do
      if run "round-$i" "$new" > "$RUNNER_TEMP/out" ; then passed=$((passed + 1)); else bad=1; cat "$RUNNER_TEMP/out"; fi
      [ $((i % 10)) != 1 ] || head -1 "$RUNNER_TEMP/out"
    done
    echo "@@REPEAT passed=$passed of ${ARG:-50}" ;;
  revert)
    # This old rule leaves a test hanging; run the tests that it concerns on their own.
    [ "$ARG" != terminal-outside ] || FILTER='FullyQualifiedName~Destroy_from_another_place'
    for name in $ARG; do
      git apply "scripts/ci/ddes-$name.patch" || { bad=1; continue; }
      if build; then LINES_MAX=${LINES_MAX:-90} run "revert-$name" "${FILTER:-$new}" && { echo "@@NOT-DETECTED $name"; bad=1; }; else bad=1; fi
      git apply -R "scripts/ci/ddes-$name.patch"
    done ;;
esac
echo "@@DONE $PART $ARG $C bad=$bad"
exit "$bad"
