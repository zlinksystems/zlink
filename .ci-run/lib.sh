cd framework/languages/node; OUT=$(mktemp -d); export PART
node20() { # prints a Node 20 directory
  for d in ~/actions-runners/*/_work/_tool/node/20.20.2/x64/bin ~/start/node20/node_modules/node/bin; do [ -x $d/node ] && { echo $d; return; }; done
  mkdir -p ~/start/node20 && npm install --silent --prefix ~/start/node20 node@20.20.2 >&2 && echo ~/start/node20/node_modules/node/bin; }
build() { npm run build > $OUT/build.log 2>&1; local c=$?; echo "build rc=$c"; [ $c = 0 ] || { grep -E "error" $OUT/build.log | head -40; exit 1; }; }
count() { grep -E '^(ℹ|#) (tests|pass|fail|cancelled|skipped)' $1 | tr '\n' ' '; echo; }
failures() { grep -E "^ *(✖|not ok)" $1 | sort | uniq -c | head -60; }
NEW="test/contract/relocated-user-spot-subscription.test.js test/contract/instance-spot-relocation-backlog.test.js"
[ $PART = both ] && NEW="$NEW test/contract/user-spot-publish-ingress.test.js"
