cd framework/languages/node; OUT=$(mktemp -d)
node20() { mkdir -p ~/node20 && npm install --silent --prefix ~/node20 node@20.20.2 >&2; echo ~/node20/node_modules/node/bin; }
build() { npm run build > $OUT/build.log 2>&1; local c=$?; echo "build rc=$c"; [ $c = 0 ] || { grep -E "error" $OUT/build.log | head -40; exit 1; }; }
count() { grep -E '^(ℹ|#) (tests|pass|fail|cancelled|skipped)' $1 | tr '\n' ' '; echo; }
show() { grep -E '^ *not ok' $1 | sort -u | head -40; grep -E -A45 '^ *not ok' $1 | cut -c1-240 | head -${2:-150}; }
T="node --test --test-reporter=tap"
checks() {
  npm run typecheck > $OUT/tc.log 2>&1; echo "typecheck rc=$?"; grep -E "error TS" $OUT/tc.log | head -20
  npm run lint > $OUT/lint.log 2>&1; echo "lint rc=$?"; grep -E "error|warning" $OUT/lint.log | head
  (cd ../../..; bash scripts/format/format.sh --check node > $OUT/fmt.log 2>&1; echo "format rc=$?"; grep -i warn $OUT/fmt.log | head)
  $T test/contract/private-member-access.test.js > $OUT/pr.log 2>&1; echo "private rc=$?"; count $OUT/pr.log; grep -iE "allowlist|unlisted|stale|fatal" $OUT/pr.log | head -20; }
one() { $2/node --experimental-websocket --test --test-reporter=tap $NEW > $OUT/new.$1.log 2>&1; local c=$?; echo "new tests $1 $($2/node -v) rc=$c"; count $OUT/new.$1.log; show $OUT/new.$1.log; }
rep() { local bad=0; for i in $(seq $3); do $2/node --experimental-websocket --test --test-reporter=tap $NEW > $OUT/r.$1.$i 2>&1 || { bad=$((bad+1)); echo "$1 run $i failed"; [ $bad -le 3 ] && show $OUT/r.$1.$i 60; }; done
  sum() { cat $OUT/r.$1.* | grep -E "^# $2" | awk '{s+=$3} END{print s}'; }
  echo "repeat $1 $($2/node -v): $3 runs, $bad failed; pass $(sum $1 pass) fail $(sum $1 fail) cancelled $(sum $1 cancelled)"; }
related() { local f=$(ls test/contract/*.test.js | grep -iE "$1" | grep -vE 'contract/sample-'); echo "related files $(echo "$f" | wc -l)"
  $2/node --experimental-websocket --test --test-reporter=tap --test-concurrency=4 $f > $OUT/rel.log 2>&1; local c=$?; echo "related $($2/node -v) rc=$c"; count $OUT/rel.log; show $OUT/rel.log 300; }
mutants() { node $D/mutate.js check; for m in $(node $D/mutate.js list $1 | grep -v ${SKIP:-none}); do node $D/mutate.js $m on; timeout 200 $T $NEW > $OUT/$m.log 2>&1; echo "== $m rc=$?"; node $D/mutate.js $m off; count $OUT/$m.log; grep -E '^ *not ok' $OUT/$m.log | sed 's/not ok [0-9]* - //' | sort -u | cut -c1-140 | head -14; done; }
m6() { for v in $@; do npm run verify:$v-runtime > $OUT/$v.log 2>&1; echo "$v rc=$?"; grep -E '^(ℹ|#) (tests|pass|fail)' $OUT/$v.log | tr '\n' ' '; echo; grep -E 'error TS|^\s*✖|^ *not ok' $OUT/$v.log | head -20; done; }
unit() { $2/node --experimental-websocket --test --test-reporter=tap --test-name-pattern=isolat test/contract/location-runtime.test.js > $OUT/unit.$1.log 2>&1; echo "isolation unit $1 rc=$?"; count $OUT/unit.$1.log; show $OUT/unit.$1.log 200; }
# each <log of a passing unit run>: runs every top test of that log alone, so that one that never ends does not hide the others
each() { grep -E '^ok [0-9]+ - ' $1 | grep -v '# SKIP' | sed 's/^ok [0-9]* - //' > $OUT/names; echo "tests run one by one: $(wc -l < $OUT/names)"
  e1() { local p=$(printf '%s' "$1" | sed 's/[][\\.*^$()+?{}|\/]/\\&/g'); timeout 60 node --test --test-reporter=tap --test-name-pattern="^$p\$" test/contract/location-runtime.test.js > /dev/null 2>&1; local c=$?; [ $c = 0 ] || echo "fails before the fix (rc=$c): $1"; }
  export -f e1; tr '\n' '\0' < $OUT/names | xargs -0 -P 4 -I{} bash -c 'e1 "$1"' _ {}; }
