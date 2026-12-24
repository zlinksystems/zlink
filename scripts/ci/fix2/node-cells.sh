#!/usr/bin/env bash
# fix2: temporary Node cells.
set +e -uo pipefail
F=test/contract/stream-listen-order.test.js; T="$RUNNER_TEMP"
run() { node --test --test-force-exit --test-reporter=tap "$2" > "$T/$1.txt" 2>&1; }
[ -e packages/nestjs/dist/index.js ] || npm run build > "$T/b0.txt" 2>&1 || { tail -30 "$T/b0.txt"; exit 1; }
bad=0 t0=$SECONDS N=20; [ "$RUNNER_OS" = Linux ] && N=100
for i in $(seq $N); do run "r$i" "$F" || { bad=$((bad+1)); [ $bad -gt 2 ] || grep -E '^ *not ok|error:|expected:|actual:|Error' "$T/r$i.txt" | cut -c1-500 | head -20; }; done
echo "@@LOOP node $(node --version) runs=$N failed=$bad $((SECONDS-t0))s pass=$(cat "$T"/r*.txt | grep -cE '^ok ')"
if [ "$RUNNER_OS" = Linux ]; then
  for f in test/contract/stream-udp.test.js test/contract/startup-validation.test.js test/contract/raw-close-failure.test.js test/contract/nestjs-module.test.js; do run x "$f"; echo "@@FILE $f rc=$? $(grep -E '^# (pass|fail) ' "$T/x.txt" | tr '\n' ' ')"; done
  (cd ../../..; git apply -R scripts/ci/fix2/nd-monitor.patch) && npm run build > "$T/b.txt" 2>&1 && { run rev "$F"; echo "@@REVERT rc=$? want=1"; grep -E '^ *(not )?ok|error:|expected:|actual:|^ *[+-] ' "$T/rev.txt" | cut -c1-300 | head -50; for f in stream-udp raw-close-failure nestjs-module; do run u test/contract/$f.test.js; echo "@@REVERT $f rc=$?"; grep -E "^not ok" "$T/u.txt"; done; }
  (cd ../../..; git apply scripts/ci/fix2/nd-monitor.patch) && npm run build > "$T/b.txt" 2>&1; echo "@@RESTORED rc=$?"
fi
exit $bad
