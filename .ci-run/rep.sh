# rep.sh <times>: repeats the new and changed tests and counts every run
. $D/lib.sh; build; node --version
bad=0
for i in $(seq $1); do
  node --test --test-reporter=tap $(cat $D/near.txt) > $O/rep 2>&1; c=$?
  echo "run $i rc=$c $(count $O/rep)"
  [ $c = 0 ] || { bad=$((bad+1)); awk '/^ *not ok /{p=30} p>0{print; p--}' $O/rep | head -120; }
done
echo "REPEAT times=$1 failed=$bad"
