set +e
R=$PWD; T=$R/.github/rn831-tmp; U=framework/languages/node/packages/stream-wire/src/internal/utf8.ts
bad=0; note() { echo "RESULT $1 rc=$2"; [ "$2" = 0 ] || bad=1; }
rm .github/workflows/framework-node.yml; cp $T/formal.yml .github/workflows/framework-node.yml
cp $U /tmp/new.ts; cp $T/utf8.old.ts $U; cd framework/languages/node
npm run build > /tmp/b0.log 2>&1; echo "OLD BUILD rc=$?"
node --test --test-reporter=tap packages/stream-wire/test/utf8.test.cjs > /tmp/red.log 2>&1; echo "OLD CODE TEST rc=$?"; grep -E "^(not )?ok|^# (pass|fail)" /tmp/red.log; grep -A22 "^not ok" /tmp/red.log
cp /tmp/new.ts $R/$U
cd $R; bash scripts/format/format.sh node > /tmp/f.log 2>&1; note format $?; git diff --stat -- framework/languages/node | tail -3
git ls-files -m -o --exclude-standard -- framework/languages/node | grep -E '\.(js|cjs|mjs|ts)$' | grep -v rn831 | sort > /tmp/files; cat /tmp/files
(cd framework/languages/node && sed 's#^framework/languages/node/##' /tmp/files | xargs npx --yes prettier@3.9.8 --write); note prettier-all $?
(cd $R; diff /tmp/new.ts $U; cat $T/shas | sha256sum -c --quiet; echo "SHA rc=$? (0: nothing was reformatted)")
echo "FORMATTED-BEGIN"; tar czf - -T /tmp/files | base64 -w 200; echo "FORMATTED-END"
cd framework/languages/node
npm run build > /tmp/b1.log 2>&1; note build $?; grep -n "error" /tmp/b1.log | head
npm run typecheck > /tmp/t.log 2>&1; note typecheck $?; tail -5 /tmp/t.log
npm run lint > /tmp/l.log 2>&1; note lint $?; tail -15 /tmp/l.log
node --test --test-reporter=tap packages/stream-wire/test/*.cjs packages/stream-connector/test/*.cjs > /tmp/u.log 2>&1; note unit $?; grep -E "^# (tests|pass|fail|skipped)" /tmp/u.log; grep -A30 "^not ok" /tmp/u.log | head -90
cd $R; P=framework/languages/unity/com.zlink.stream-connector.webgl/Plugins/WebGL/zlink-stream-connector.jspre
echo "BUNDLE-BEGIN"; gzip -9c $P | base64 -w 200; echo "BUNDLE-END"; sha256sum $P
exit $bad
