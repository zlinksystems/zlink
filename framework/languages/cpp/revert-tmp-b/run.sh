# run.sh <program folder> <expected number of programs>
# Prints one line per program. A 00 program has nothing reverted and must pass. Every other one must fail in an
# assertion (the relay keeps the last lines that say "tests passed"): a crash, a timeout or a missing program does not count as caught.
cd "$1" || exit 1
one() {
  filter='LocationStoreId.*:LocationStoreFormat.*:*OwnerTokenReleaseWait*:*WritingOwnerLease*:IsolatedRecordRemoval.*:*ClaimInAChangedStore*:*ReleaseWaitNeedsBothClocks*:*FixedRid*:*StaleOutsideEpisode*:*WithoutReclaimWait*'
  out=$(mktemp); GTEST_FILTER=$filter timeout 200 ./"$1" > "$out" 2>&1; rc=$?
  tests=$(grep -aoE '^\[  FAILED  \] [A-Za-z/]+\.[A-Za-z]+(/[A-Za-z0-9_]+)?' "$out" | sed 's/^\[  FAILED  \] //; s/ZLinkFramework//; s/CppFrameworkOpaqueLocationStore/Opaque/' | sort -u | tr '\n' ' ')
  lines=$(grep -aoE '[a-z_]+\.[ch]pp:[0-9]+: Failure' "$out" | sed 's/test_cpp_framework_//; s/: Failure//' | sort -u | head -8 | tr '\n' ' ')
  bad=
  case $1 in
    revertb_00*) [ $rc = 0 ] && grep -aqE '^\[ +OK \]' "$out" || bad=WRONG;;
    *) { [ $rc = 1 ] && [ -n "$tests" ]; } || bad=WRONG;;
  esac
  echo "UNDONE (tests passed) ${1#revertb_} rc=$rc ok=$(grep -acE '^\[ +OK \]' "$out") $bad FAILED: $tests| $lines" | cut -c1-900
  [ -z "$bad" ] || tail -n 4 "$out" | cut -c1-250 | sed 's/^/ Actual > /'
  rm -f "$out"
}
export -f one
r=$(ls | grep '^revertb_[0-9]' | grep -v '\.' | xargs -P 4 -I{} bash -c 'one {}' | sort); echo "$r"
n=$(echo "$r" | grep -c '^UNDONE'); w=$(echo "$r" | grep -c '^UNDONE.* WRONG FAILED:')
echo "UNDONE (tests passed) summary programs=$n expected=$2 wrong=$w"
[ "$n" = "$2" ] && [ "$w" = 0 ]
