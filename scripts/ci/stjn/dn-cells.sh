set +e -uo pipefail
bad=0; pids=()
T='FullyQualifiedName~ShutdownHeldHandlerTests'; Q='FullyQualifiedName~ChannelApplicationDispatchQueueShutdownTests'
P='FullyQualifiedName~MeshApplicationWorkerTests|FullyQualifiedName~ApplicationSourceStopTests'
build() { dotnet build "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly || { echo "@@BUILD-FAILED $1"; exit 1; }; }
report() { # <log>
  grep -E '^  Failed ' "$1" | sort | uniq -c | cut -c1-260 | head -60
  grep -E -A14 'Error Message:' "$1" | grep -vE '^ *at (System|Xunit)\.|^--- End' | cut -c1-420 | head -${2:-160}
}
# cell <pass|fail> <label> <filter>
cell() {
  local must="$1" label="$2" filter="$3" rc=0 got=pass log="$RUNNER_TEMP/$2.log" t0=$SECONDS
  dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --filter "$filter" \
    --blame-hang --blame-hang-timeout 5m -- RunConfiguration.TreatNoTestsAsError=true > "$log" 2>&1 || rc=$?
  [ "$rc" = 0 ] || got=fail
  { echo "@@CELL $label want=$must got=$got rc=$rc $((SECONDS-t0))s | $(grep -E '(Passed|Failed)!' "$log" | tr -s ' ')"
    [ "$must" = "$got" ] || echo "@@UNEXPECTED $label"
    [ "$rc" = 0 ] || report "$log"; } > "$RUNNER_TEMP/$label.out"
  cat "$RUNNER_TEMP/$label.out"
  [ "$must" = "$got" ]
}
case "$PART" in
  forced)
    build forced
    dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --filter "FullyQualifiedName~ForcedStopPublishTests" --logger "console;verbosity=detailed" --blame-hang --blame-hang-timeout 5m -- RunConfiguration.TreatNoTestsAsError=true > "$RUNNER_TEMP/forced.log" 2>&1
    echo "@@CELL forced rc=$?"; grep -E "@@FACT|^ *(Passed|Failed) " "$RUNNER_TEMP/forced.log" | sort -u | cut -c1-3000; report "$RUNNER_TEMP/forced.log" 60 ;;
  new) build new; cell pass new "$T|$Q|$P" || bad=1 ;;
  before)
    git apply -R scripts/ci/stjn/src-dotnet.patch || exit 1
    build before; cell fail before "$T" || bad=1 ;;
  reverts)
    for name in dn-token dn-shared dn-expire dn-late; do
      python3 scripts/ci/stjn/revert.py "$name" || exit 1
      build "$name"; cell fail "revert-$name" "$T|$Q|$P" || bad=1
      git checkout -- framework/languages/dotnet/src 2>/dev/null
    done ;;
  related)
    build related
    n=FullyQualifiedName; b='&native!=true'
    # Three filters that do not overlap and together match every related name.
    cell pass related-stop "($n~Stop|$n~Shutdown|$n~Drain)$b" & pids+=($!)
    cell pass related-mesh "($n~Mesh&$n!~Stop&$n!~Shutdown&$n!~Drain)$b" & pids+=($!)
    cell pass related-dispatch "(($n~Dispatch|$n~Pump|$n~ClientServer|$n~Fanout)&$n!~Mesh&$n!~Stop&$n!~Shutdown&$n!~Drain)$b" & pids+=($!)
    for p in "${pids[@]}"; do wait "$p" || bad=1; done ;;
  repeat)
    build repeat; ok=0
    # Two processes at a time; every round is a new process.
    round() { dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --filter "$T|FullyQualifiedName~ApplicationSourceStopTests|$Q.Dispose_returns_when" --blame-hang --blame-hang-timeout 5m -- RunConfiguration.TreatNoTestsAsError=true > "$RUNNER_TEMP/r$1.log" 2>&1; }
    for ((r = 1; r <= ROUNDS; r += 2)); do
      round "$r" & a=$!; n=$((r+1)); round "$n" & b=$!
      if wait "$a"; then ok=$((ok+1)); else bad=1; echo "@@ROUND $r failed"; report "$RUNNER_TEMP/r$r.log" 60; fi
      if wait "$b"; then ok=$((ok+1)); else bad=1; echo "@@ROUND $n failed"; report "$RUNNER_TEMP/r$n.log" 60; fi
    done
    echo "@@REPEAT rounds=$ROUNDS ok=$ok $((SECONDS))s | $(grep -hE '(Passed|Failed)!' "$RUNNER_TEMP"/r*.log | tr -s ' ' | sed 's/, Duration.*//' | sort | uniq -c | tr '\n' ';')" ;;
esac
echo "@@DONE bad=$bad"; exit "$bad"
