set +e -uo pipefail
ROOT="$(cd ../../.. && pwd)"
STOP=test/contract/shutdown-held-handler.test.js
JOIN="test/contract/actor-joined-callback-failure.test.js test/contract/same-node-actor-join.test.js"
bad=0
summary() { # <log>
  grep -E '^# (tests|pass|fail|skipped)' "$1" | tr '\n' ' '; echo
  grep -E '^ *not ok' "$1" | cut -c1-200 | head -40
  grep -E '^ *(error:|expected:|actual:)' -A3 "$1" | cut -c1-900 | head -${2:-120}
}
# cell <pass|fail> <label> <files...>
cell() {
  local must="$1" label="$2" got=pass log="$RUNNER_TEMP/$2.txt" t0=$SECONDS; shift 2
  node --test --test-timeout=300000 --test-reporter=tap "$@" > "$log" 2>&1 || got=fail
  { echo "@@CELL $label want=$must got=$got $((SECONDS-t0))s | $(summary "$log" 0 | head -1)"
    [ "$must" = "$got" ] || echo "@@UNEXPECTED $label"
    [ "$got" = pass ] || summary "$log" | tail -n +2; } > "$log.out"
  cat "$log.out"
  [ "$must" = "$got" ] || bad=1
}
rebuild() { node node_modules/typescript/bin/tsc -b tsconfig.build.json || { echo "@@BUILD-FAILED"; exit 1; }; }
reverts() { # <files> <names...>
  local files="$1" name; shift
  for name in "$@"; do
    (cd "$ROOT" && python3 scripts/ci/stjn/revert.py "$name") || exit 1
    rebuild; cell fail "revert-$name" $files
    (cd "$ROOT" && git checkout -- framework/languages/node/packages)
  done
}
case "$PART" in
  new)
    npm run lint > "$RUNNER_TEMP/lint.txt" 2>&1 || { bad=1; echo "@@LINT"; tail -30 "$RUNNER_TEMP/lint.txt"; }
    cell pass stop $STOP
    cell pass join $JOIN
    cell pass private-access test/contract/private-member-access.test.js
    [ -z "${FACTS:-}" ] || true ;;
  before)
    (cd "$ROOT" && git apply -R scripts/ci/stjn/src-node.patch) || exit 1
    rebuild; cell fail before-stop $STOP; cell fail before-join $JOIN ;;
  revert-stop) reverts "$STOP" node-channel node-route node-subscriber node-manual node-transition node-automatic ;;
  revert-join) reverts "$JOIN" join-user join-entry join-report ;;
  related)
    mapfile -t files < <(ls test/contract/*.test.js | grep -iE 'shutdown|drain|stop|channel|fanout|join|client-server|spot-|entry-|dispatch' | grep -vE '/(sample-|tictactoe-|node-sample)')
    echo "@@RELATED files=${#files[@]}"
    cell pass related --test-concurrency=3 "${files[@]}" ;;
  repeat)
    ok=0
    for ((r = 1; r <= ROUNDS; r++)); do
      log="$RUNNER_TEMP/r$r.txt"
      if node --test --test-timeout=300000 --test-reporter=tap $STOP $JOIN > "$log" 2>&1; then ok=$((ok+1)); else bad=1; echo "@@ROUND $r failed"; summary "$log"; fi
    done
    echo "@@REPEAT rounds=$ROUNDS ok=$ok tests=$(cat "$RUNNER_TEMP"/r*.txt | awk '/^# pass/{p+=$3} /^# fail/{f+=$3} END{print "pass " p " fail " f}') $((SECONDS))s"
    if [ "$RUNNER_OS" = Windows ]; then left=$(tasklist | grep -ic held-handler); else left=$(pgrep -fc shutdown-held-handler-process); fi
    echo "@@LEFT processes=$left" ;;
esac
echo "@@DONE bad=$bad"; exit $bad
