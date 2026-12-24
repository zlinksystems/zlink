#!/usr/bin/env bash
set -u
# ptrace_scope is 1 there: the process itself lets gdb attach.
allow='import ctypes,os,sys; ctypes.CDLL(None).prctl(0x59616d61, ctypes.c_ulong(-1), 0, 0, 0); os.execv(sys.argv[1], sys.argv[1:])'
exe=$(find "$PWD" "${RUNNER_TEMP}" -name zlink_cpp_framework_tests -type f -perm -u+x 2>/dev/null | head -1); echo "exe=$exe"; cd "$(dirname "$exe")"
bad=0
for i in $(seq 1 3); do
  s=$(date +%s%N); python3 -c "$allow" "$exe" test_cpp_framework_spot_relocation_single_execution --gtest_filter='*AcceptedItemsRunOnceInOrderOnTheTarget/FrameworkManagedSpotSend' > "$RUNNER_TEMP/r.log" 2>&1 & p=$!
  for k in $(seq 1 750); do kill -0 $p 2>/dev/null || break; sleep 0.2; done
  stuck=; if kill -0 $p 2>/dev/null; then stuck=1; gdb -p $p -batch -ex 'set pagination off' -ex 'thread apply all bt 30' > "$RUNNER_TEMP/g.log" 2>&1; kill -9 $p; fi
  wait $p; r=$?; echo "RUN $i rc=$r $(( ($(date +%s%N)-s)/1000000 ))ms ${stuck:+STUCK}"
  if [ $r != 0 ]; then bad=$((bad+1)); tail -c 400000 "$RUNNER_TEMP/r.log"; [ -n "$stuck" ] && grep -vE '^\[New LWP|^warning' "$RUNNER_TEMP/g.log" | cut -c1-260 | head -900; [ $bad -ge 3 ] && break; fi
done
echo "RUNS failed=$bad"; [ $bad = 0 ]
