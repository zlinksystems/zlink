#!/bin/bash
# usage: run.sh <check|new|repeat:N|related> [variant patch applied before the build]
set -u
script=$1 variant=${2:-}
out="${RUNNER_TEMP}/out"; mkdir -p "$out"
new=test/contract/per-actor-spot-relocation.test.js
if [ -n "$variant" ]; then (cd ../../.. && git apply --whitespace=nowarn "framework/languages/node/.ndpa/$variant.patch") || exit 9; fi
changed=$(cd ../../.. && git diff --name-only HEAD~0 >/dev/null; cat framework/languages/node/.ndpa/files.txt)
if [ "$script" = check ]; then
  node node_modules/prettier/bin/prettier.cjs --check $changed; echo "PRETTIER exit $?"
  cp -r packages "$out/p" 2>/dev/null
  node node_modules/prettier/bin/prettier.cjs --write $changed >/dev/null; git diff -- packages test | grep '^[-+@]'
  npm run build > "$out/build.txt" 2>&1; b=$?; echo "BUILD exit $b"; [ $b = 0 ] || { grep -E "error|Error" "$out/build.txt" | head -40; exit 1; }
  node node_modules/eslint/bin/eslint.js $(echo $changed | tr ' ' '\n' | grep '^packages/.*\.ts$') ; echo "ESLINT exit $?"
else
  npm run build > "$out/build.txt" 2>&1 || { grep -E "error" "$out/build.txt" | head -40; exit 1; }
fi
summary() { grep -E "^(✔|✖|ℹ (tests|pass|fail))|^  (✔|✖)" "$1" | sort | uniq -c; }
detail() { sed -n '/failing tests:/,$p' "$1" | head -${2:-160}; }
status=0
unit="--test-name-pattern=relocated.Spot.source.closes test/contract/actor-handoff.test.js"
one() { node --test --test-force-exit --test-reporter=spec $new; }
case $script in
  check|new)
    one > "$out/new.txt" 2>&1 || status=1
    echo "== NEW"; grep FACT "$out/new.txt"; summary "$out/new.txt"; detail "$out/new.txt" 220
    node --test --test-force-exit --test-reporter=spec $unit > "$out/unit.txt" 2>&1 || status=1
    echo "== UNIT"; summary "$out/unit.txt"; detail "$out/unit.txt" 60
    ;;
  repeat:*)
    n=${script#repeat:}; pass=0; fail=0
    for i in $(seq "$n"); do
      if one > "$out/r$i.txt" 2>&1 && grep -qx "ℹ pass 9" "$out/r$i.txt"; then pass=$((pass+1)); else fail=$((fail+1)); [ $fail -le 3 ] && detail "$out/r$i.txt" 80; fi
    done
    echo "== REPEAT pass $pass fail $fail of $n"; [ $fail = 0 ] || status=1
    ;;
  diag:*)
    n=${script#diag:}; f=test/contract/diagnostic-delivery.test.js; pass=0; bad=0
    for i in $(seq "$n"); do timeout -k 5 110 node --test --test-force-exit --test-reporter=spec $f > "$out/d$i.txt" 2>&1; e=$?; if [ $e = 0 ]; then pass=$((pass+1)); else bad=$((bad+1)); echo "run $i exit $e"; tail -15 "$out/d$i.txt"; fi; done
    echo "== DIAG pass $pass bad $bad of $n"
    ;;
esac
if [ "$script" = check ] || [ "$script" = related ]; then
  for gate in m6b m6c; do
    npm run verify:$gate-runtime > "$out/$gate.txt" 2>&1; e=$?; echo "== $gate exit $e"; grep -E "^(#|ℹ) (tests|pass|fail)|error TS" "$out/$gate.txt" | sort | uniq -c | head -30
    [ $e = 0 ] || { status=1; grep -nE "^\s*not ok|✖|AssertionError|Error:" "$out/$gate.txt" | head -40; detail "$out/$gate.txt" 120; }
  done
  grep -lEi "relocat|per_actor|PerActor|spot.?close|onClosing|drain|membership|SerialTurnExecutor|SerialExecutor|ExecutionBarrier" test/contract/*.test.js | grep -vE "/(sample-|tictactoe-|node-sample)" | grep -v "$new" > "$out/files.txt"
  echo "== RELATED files $(wc -l < "$out/files.txt")"
  mkdir -p "$out/rel"; export OUT="$out"
  xargs -P 3 -I{} bash -c 'n=$(basename {}); timeout -k 5 400 node --test --test-force-exit --test-reporter=spec {} > "$OUT/rel/$n.txt" 2>&1 && echo "pass {}" || echo "FAIL {}"' < "$out/files.txt" > "$out/rel.txt"
  sort "$out/rel.txt" | cut -d' ' -f1 | uniq -c
  cat "$out"/rel/*.txt | awk '/^ℹ (tests|pass|fail|skipped) /{s[$2]+=$3} END{for(k in s) print "RELATED",k,s[k]}'
  for f in "$out"/rel/*.txt; do grep -q '^ℹ tests' "$f" || echo "NOSUMMARY $(basename "$f")"; echo "COUNT $(basename "$f" .txt) $(grep -hE '^ℹ (tests|pass|fail|skipped) ' "$f" | cut -d' ' -f2- | tr '\n' ' ')"; done
  grep FAIL "$out/rel.txt" | while read -r _ f; do status=1; echo "== FAIL $f"; detail "$out/rel/$(basename "$f").txt" 90; done
  grep -q FAIL "$out/rel.txt" && status=1
fi
exit $status
