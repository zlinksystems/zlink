# The new and rewritten tests, once, with their details
. $D/lib.sh; build
node --test --test-reporter=spec $(cat $D/near.txt) > $O/near 2>&1; echo "near rc=$?"; sed -n '/^ℹ tests/,$p' $O/near | head -700
node $D/dump.js
