# run.sh <program folder> <expected number of programs> <folder with the test names of each program>
# A 00 program has nothing reverted: its five tests pass 20 times. Every other program runs all five tests 5 times,
# and the tests listed for it must fail in an assertion each time. A crash or a timeout does not count as caught.
cd "$1" || exit 1
export E=$3
one() {
  name=${1#reverto_}; want=$(cat "$E/$name"); times=5; case $name in 00*) times=20;; esac
  out=$(mktemp); timeout 500 ./"$1" --gtest_repeat=$times > "$out" 2>&1; rc=$?
  runs=$(grep -acE '^\[ RUN      \]' "$out"); bad=; [ "$runs" = $((times * 5)) ] || bad=WRONG
  line=
  for t in $(grep -aoE '^\[ RUN      \] [A-Za-z.]+' "$out" | sed 's/.*\] //' | sort -u); do
    ok=$(grep -acE "^\[       OK \] $t( |\$)" "$out")
    line="$line ${t#*.}=$ok/$times"
    case $name in 00*) [ "$ok" = $times ] || bad=WRONG;; *) case ":$want:" in *":$t:"*) [ "$ok" = 0 ] || bad=WRONG;; esac;; esac
  done
  case $name in 00*) [ $rc = 0 ] || bad=WRONG;; *) [ $rc = 1 ] || bad=WRONG;; esac
  echo "UNDONE Actual $name rc=$rc runs=$runs $bad passed:$line"
  grep -aE 'order.cpp:[0-9]+: Failure|Which is: \{' "$out" | sed 's/.*order.cpp/order.cpp/; s/^ *//' | sort | uniq -c | sort -rn | head -5 | sed "s/^/ Actual $name > /"
  case $name$bad in 00*WRONG|*WRONG) grep -avE '^\[ (RUN|      OK|CONTEXTS)' "$out" | tail -n 6 | cut -c1-250 | sed "s/^/ Actual $name tail > /";; esac
  rm -f "$out"
}
export -f one
r=$(ls | grep '^reverto_[0r]' | grep -v '\.' | xargs -P 2 -I{} bash -c 'one {}'); echo "$r" | grep "^UNDONE"; echo "$r" | grep -v "^UNDONE"
n=$(echo "$r" | grep -c '^UNDONE'); w=$(echo "$r" | grep -c '^UNDONE.* WRONG passed:')
echo "UNDONE Actual summary programs=$n expected=$2 wrong=$w"
[ "$n" = "$2" ] && [ "$w" = 0 ]
