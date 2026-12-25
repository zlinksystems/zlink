# Common parts of the remote runs. D holds this folder.
cd framework/languages/node; O=$(mktemp -d)
build() { npm run build > $O/build 2>&1; local c=$?; echo "build rc=$c"; [ $c = 0 ] || { grep -E "error" $O/build | head -80; exit 1; }; }
count() { grep -E '^(ℹ|#) (tests|pass|fail|cancelled|skipped)' $1 | tr '\n' ' '; echo; }
failures() { grep -aE "^ *(✖|not ok)" $1 | sed -E 's/ \([0-9.]+ms\)//' | sort | uniq -c | head -80; }
one() { # one <file>...: a run with its counts
  node --test --test-reporter=tap "$@" > $O/one 2>&1; echo "rc=$?"; count $O/one; failures $O/one; }
