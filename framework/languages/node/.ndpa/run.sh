#!/bin/bash
set -euo pipefail
script=$1
variant=$2
new=test/contract/per-actor-spot-relocation.test.js
handoff=test/contract/actor-handoff.test.js
if [ -n "$variant" ]; then
  (cd ../../.. && git apply "framework/languages/node/.ndpa/$variant.patch")
fi
npm run build
one() { node --test-reporter=tap "$new"; }
handoff_case() {
  node --test-name-pattern='a relocated Spot source closes' --test-reporter=tap "$handoff"
}
case "$script" in
  new)
    status=0
    one || status=$?
    handoff_case || status=$?
    exit "$status"
    ;;
  repeat:*)
    pass=0
    fail=0
    count=${script#repeat:}
    for i in $(seq "$count"); do
      if one > "$RUNNER_TEMP/run.txt" 2>&1 && grep -qx '# pass 14' "$RUNNER_TEMP/run.txt"; then
        pass=$((pass+1))
      else
        fail=$((fail+1))
        if [ "$fail" -le 3 ]; then cat "$RUNNER_TEMP/run.txt"; fi
      fi
      if [ "$i" = 1 ] || [ $((i % 10)) = 0 ]; then echo "attempt $i: pass $pass fail $fail of $count"; fi
    done
    echo "REPEAT pass $pass fail $fail of $count"
    handoff_case
    [ "$fail" = 0 ]
    ;;
  join-race)
    ZLINK_DEBUG_FRAMEWORK_RELOCATION=1 node --test-name-pattern='host relocation waits for a member Join' --test-reporter=tap "$new"
    ;;
  related)
    status=0
    files='packages/framework/src/runtime/spots/index.ts packages/framework/src/runtime/spots/spot-actor-membership.ts test/contract/per-actor-spot-relocation.test.js'
    node node_modules/prettier/bin/prettier.cjs --check $files || echo FORMAT_FAILED
    node node_modules/prettier/bin/prettier.cjs --write $files
    git diff -- packages test
    node node_modules/eslint/bin/eslint.js packages/framework/src/runtime/spots/{index,spot-actor-membership}.ts
    echo "lint rc $?"
    git ls-files test | grep -Ei '(spot|actor|relocation|handoff).*\.test\.js$' > "$RUNNER_TEMP/related-files"
    echo "RELATED FILES $(wc -l < "$RUNNER_TEMP/related-files")"
    mkdir "$RUNNER_TEMP/related"
    export RUNNER_TEMP
    xargs -P 3 -I{} bash -c '
      log="$RUNNER_TEMP/related/$(basename "$1").txt"
      code=0
      timeout -k 5 400 node --test-reporter=tap "$1" > "$log" 2>&1 || code=$?
      echo "$code $1"
      if [ "$code" != 0 ]; then tail -70 "$log"; fi
      exit "$code"
    ' _ {} < "$RUNNER_TEMP/related-files" || status=1
    awk '/^# (tests|pass|fail|skipped) / {s[$2]+=$3} END {for (k in s) print "RELATED", k, s[k]}' "$RUNNER_TEMP"/related/*.txt

    exit "$status"
    ;;
esac
