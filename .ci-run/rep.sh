# rep.sh <times>: repeats the new and changed tests, m6b and m6c with them, and counts every run
. $D/lib.sh; build; node --version
for g in m6b m6c; do npm run verify:$g-runtime > $O/$g 2>&1; echo "$g rc=$? $(count $O/$g)"; grep -E "error TS" $O/$g | head; awk '/^ *not ok /{p=30} p>0{print; p--}' $O/$g | head -90; done
bad=0
for i in $(seq $1); do
  node --test --test-reporter=tap $(cat $D/near.txt) build/m6b-runtime/languages/node/test/m6b/m6b-*.contract.js build/m6c-runtime/languages/node/test/m6c/m6c-*.contract.js > $O/rep 2>&1; c=$?
  echo "run $i rc=$c $(count $O/rep)"
  [ $c = 0 ] || { bad=$((bad+1)); awk '/^ *not ok /{p=30} p>0{print; p--}' $O/rep | head -120; }
done
echo "REPEAT times=$1 failed=$bad"
