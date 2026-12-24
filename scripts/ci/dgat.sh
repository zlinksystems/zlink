#!/usr/bin/env bash
# Temporary: cells of one test run.
set +e -uo pipefail
bad=0
SPOTS=framework/languages/dotnet/src/Zlink.Framework/Runtime/Spots
NEW='FullyQualifiedName~EntrySpotGateTests|FullyQualifiedName~CreationDeadlineTests'
PY=python3; command -v python3 >/dev/null || PY=python
TIMEOUT=""; [ "$(uname -s)" = Linux ] && TIMEOUT="timeout -k 30 25m"
export PROBE_OUT="$RUNNER_TEMP/probe.txt"
case "$(uname -s)" in MINGW*|MSYS*) PROBE_OUT=$(cygpath -w "$PROBE_OUT");; esac

build() { dotnet build "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly || { echo "@@BUILD_FAIL"; exit 1; }; }
run() { ${TIMEOUT} dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --filter "$1" \
  --blame-hang --blame-hang-timeout 5m -- RunConfiguration.TreatNoTestsAsError=true > "$2" 2>&1; }
cell() { # want label filter
  local rc=0 got=pass log="$RUNNER_TEMP/$2.log" t0=$SECONDS
  run "$3" "$log" || rc=$?
  [ "$rc" = 0 ] || got=fail
  echo "@@CELL $2 want=$1 got=$got rc=$rc $((SECONDS-t0))s | $(grep -E '(Passed|Failed)!' "$log" | tr -s ' ' | tr '\n' ' ')"
  [ "$1" = any ] || [ "$1" = "$got" ] || { bad=1; echo "@@UNEXPECTED $2"; }
  [ "$rc" = 0 ] || {
    grep -E '^ +Failed ' "$log" | sort | head -70
    grep -E -A22 'Error Message:' "$log" | grep -vE '^ *at (System|Xunit)\.|^--- End' | sed -E 's#(/home/runner/work/zlink/zlink|/Users/runner/work/zlink/zlink|D:.a.zlink.zlink)[/\\]##g' | cut -c1-260 | head -${LINES_MAX:-90}
  }
}
mutate() { "$PY" - "$1" <<'P'
import sys
d='framework/languages/dotnet/src/Zlink.Framework/Runtime/Spots/'
e=d+'ZLinkEntrySpotActivationExecution.cs'; a=d+'ZLinkEntrySpotActivation.cs'
new='if (CurrentTurn is not null)'; old='if (ReferenceEquals(Current.Value, this))'
def sub(p,o,n,count,index=None):
    s=open(p,encoding='utf-8',newline='').read(); assert s.count(o)==count,(o,s.count(o))
    if index is None: s=s.replace(o,n)
    else:
        parts=s.split(o); s=o.join(parts[:index+1])+n+o.join(parts[index+1:])
    open(p,'w',encoding='utf-8',newline='').write(s)
m=sys.argv[1]
if m=='before': sub(e,new,old,3)
elif m=='plain': sub(e,new,old,3,0)
elif m=='state': sub(e,new,old,3,1)
elif m=='lifecycle': sub(e,new,old,3,2)
elif m=='ended': sub(a,'is { Item.Completion.IsCompleted: false } turn','is { } turn',1)
elif m=='never': sub(e,new,'if (CurrentTurn is not null && Environment.TickCount64 < 0)',3)
else: raise SystemExit('unknown '+m)
P
[ $? = 0 ] || { echo "@@MUTATE_FAIL $1"; exit 1; }; }
restore() { git checkout -- "$SPOTS"; }

case "$PART" in
  format)
    bash scripts/format/format.sh --check dotnet; rc=$?; echo "@@FORMAT rc=$rc"
    if [ $rc != 0 ]; then bash scripts/format/format.sh dotnet >/dev/null 2>&1; git diff | sed 's/^/@@D /'; bad=1; fi
    python3 scripts/ci/check-dotnet-test-private-access.py; echo "@@PRIVATE rc=$?"
    ;;
  probe)
    sed -i 's#^\( *\)<Compile Include="Runtime/EntrySpotGateTests.cs"/>#&<Compile Include="Runtime/EntrySpotGateProbe.cs"/>#' "$FRAMEWORK_UNIT_TESTS"
    want=pass; [ "$ARG" = after ] || { mutate "$ARG"; want=fail; }
    build
    cell "$want" "new-$ARG" "$NEW"
    LINES_MAX=60 cell any "probe-$ARG" 'FullyQualifiedName~EntrySpotGateProbe'
    cat "$RUNNER_TEMP/probe.txt"
    ;;
  related)
    [ "$ARG" = after ] || mutate "$ARG"
    build
    cell any "related-$ARG" "$FILTER"
    ;;
  moves)
    [ "$ARG" = after ] || mutate "$ARG"
    build
    cell any "moves-$ARG" '(FullyQualifiedName~Relocat|FullyQualifiedName~Handoff|FullyQualifiedName~Session|FullyQualifiedName~Spot|FullyQualifiedName~Shutdown)&native!=true'
    ;;
  suspects)
    [ "$ARG" = after ] || mutate "$ARG"
    build
    for load in 0 4; do
      pids=(); for _ in $(seq 1 $load); do (while :; do :; done) & pids+=($!); done
      for t in ActorCreateCompletion_AfterHandoverTimeout_ReplaysOnCurrentRoute DelayedSourceLeaveCannotUseRetiredContextAfterActorReturns; do
        ok=0; fail=0; t0=$SECONDS
        for i in $(seq 1 60); do
          log="$RUNNER_TEMP/s.log"
          if run "FullyQualifiedName~$t" "$log"; then ok=$((ok+1)); else fail=$((fail+1)); [ $fail -gt 2 ] || grep -E -A8 'Error Message:' "$log" | cut -c1-300; fi
        done
        echo "@@SUSPECT $ARG load=$load $t ok=$ok fail=$fail $((SECONDS-t0))s"
      done
      for p in ${pids[@]+"${pids[@]}"}; do kill $p; done
    done
    ;;
  repeat)
    build; ok=0; fail=0; t0=$SECONDS; total=0
    for i in $(seq 1 "$ARG"); do
      log="$RUNNER_TEMP/round-$i.log"
      if run "$NEW" "$log"; then ok=$((ok+1)); else fail=$((fail+1)); echo "@@ROUND_FAIL $i"; grep -E -A14 '^ +Failed |Error Message:' "$log" | head -40; fi
      n=$(grep -oE 'Passed: +[0-9]+' "$log" | grep -oE '[0-9]+' | tail -1); total=$((total+${n:-0}))
    done
    echo "@@ROUNDS ok=$ok fail=$fail passed_tests=$total $((SECONDS-t0))s | $(grep -E '(Passed|Failed)!' "$log" | tr -s ' ')"
    [ "$fail" = 0 ] || bad=1
    ;;
  revert)
    for m in $ARG; do mutate "$m"; build; LINES_MAX=40 cell fail "revert-$m" "$NEW"; restore; done
    ;;
esac
echo "@@DONE bad=$bad"; exit "$bad"
