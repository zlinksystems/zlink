#!/bin/bash
# hang.sh <hogs> <minutes>: repeats one test under CPU load; when it hangs, prints the Java and the native stacks.
out=/proc/$PPID/fd/1; R=zlink-framework-core/build; p=()
sudo apt-get install -y gdb > /dev/null 2>&1 || { sudo apt-get update > /dev/null 2>&1; sudo apt-get install -y gdb > /dev/null 2>&1; }; echo "HANG gdb: $(gdb --version | head -1)" > $out
for i in $(seq $1); do (while :; do :; done) & p+=($!); done
end=$(( $(date +%s)+$2*60 )); round=0; total=0
while [ $(date +%s) -lt $end ]; do
  round=$((round+1)); rm -rf $R/test-results/test $R/test-events
  ./gradlew --no-daemon --max-workers=2 -Pzlink.includeSamples=false :zlink-framework-core:test --tests '*ZLinkJavaRawMeshNodeM6ATest.descriptorFenceReplacesEndpointOnlyIntent' > hang.log 2>&1 & g=$!
  while kill -0 $g 2>/dev/null; do
    sleep 5; f=$(ls -t $R/test-events/test/*.log 2>/dev/null | head -1); [ -n "$f" ] || continue
    if [ $(( $(date +%s)-$(stat -c %Y $f) )) -gt 90 ]; then
      n=$(grep -c "STARTED.*repetition" $f); j=$(basename $f .log)
      { echo "HANG round $round after $n repetitions (total $((total+n)))"; grep STARTED $f | tail -1; jstack -l $j | grep -A12 '"Test worker"' | sed 's/^/HANGJ /'
        sudo gdb -p $j -batch -ex 'set pagination off' -ex 'info sharedlibrary zlink' -ex 'thread apply all bt 25' 2>/dev/null | sed 's/^/HANGN /'; } > $out 2>&1
      kill "${p[@]}"; pkill -f GradleWorkerMain; kill $g; exit 1
    fi
  done
  wait $g; rc=$?; f=$(ls -S $R/test-events/test/*.log | head -1); n=$(grep -c "ENDED.*repetition" $f); total=$((total+n)); echo "HANG round $round rc=$rc repetitions $n total $total" > $out
  [ $rc = 0 ] || { grep -E -A5 ' FAILED$' hang.log | head -12 | sed 's/^/HANGF /' > $out; }
done
kill "${p[@]}"; exit 0
