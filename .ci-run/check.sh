. $D/lib.sh; build
(npm run typecheck > $O/tc 2>&1; echo "typecheck rc=$?" >> $O/tc) &
(npm run lint > $O/lint 2>&1; echo "lint rc=$?" >> $O/lint) &
(bash $D/fmt.sh > $O/fmt 2>&1) &
wait
grep -E "error TS|rc=" $O/tc | head -80; tail -40 $O/lint; cat $O/fmt
one test/contract/private-member-access.test.js
