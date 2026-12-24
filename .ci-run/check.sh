. $D/lib.sh; build
(npm run typecheck > $O/tc 2>&1; echo "typecheck rc=$?" >> $O/tc) &
(npm run lint > $O/lint 2>&1; echo "lint rc=$?" >> $O/lint) &
(node node_modules/prettier/bin/prettier.cjs --check $(cat $D/files.txt) > $O/fmt 2>&1; echo "format rc=$?" >> $O/fmt) &
wait
grep -E "error TS|rc=" $O/tc | head -60; tail -40 $O/lint; tail -60 $O/fmt
