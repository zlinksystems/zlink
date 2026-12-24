#!/usr/bin/env bash
# fix2: temporary runner cells. Usage: cells.sh <part> <configuration> <framework>
set +e -uo pipefail
PART="$1" C="$2" F="$3" T="${RUNNER_TEMP}"
P=framework/languages/dotnet/tests/Zlink.Framework.UnitTests/Zlink.Framework.UnitTests.csproj
build() { dotnet build "$P" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly || { echo "@@BUILD FAILED $1"; exit 1; }; }
show() { grep -E '^  Failed |@@V' "$1" | sort | uniq -c | head -40
  grep -E -A14 'Error Message:' "$1" | grep -vE '^ *at (System|Xunit)\.|^--- End' | cut -c1-420 | head -${2:-70}; }
one() { dotnet test "$P" -c "$C" -f "$F" --no-build --filter "$2" --blame-hang --blame-hang-timeout 5m \
  -- RunConfiguration.TreatNoTestsAsError=true > "$1" 2>&1; }
# cell <label> <pass|fail> <filter>
cell() { local rc=0 got=pass t0=$SECONDS; one "$T/$1.log" "$3" || rc=$?; [ $rc = 0 ] || got=fail
  local mark=ok; [ "$2" = "$got" ] || mark=UNEXPECTED
  echo "@@CELL $1 want=$2 got=$got $mark $((SECONDS-t0))s | $(grep -E '(Passed|Failed)!' "$T/$1.log" | tr -s ' ')"
  [ $rc = 0 ] || show "$T/$1.log"; }
# loop <label> <count> <filter>: two workers share the runs
loop() { local t0=$SECONDS bad=0 w pids=(); for w in 1 2; do ( for i in $(seq $w 2 "$2"); do one "$T/$1-$i.log" "$3" || echo "$i" >> "$T/$1.bad"; done ) & pids+=($!); done; wait "${pids[@]}"
  [ -e "$T/$1.bad" ] && bad=$(wc -l < "$T/$1.bad")
  echo "@@LOOP $1 $C runs=$2 failed=$bad $((SECONDS-t0))s | tests passed in all: $(cat "$T/$1"-*.log | sed -nE 's/.*Passed: +([0-9]+),.*/\1/p' | awk '{n+=$1} END {print n+0}')"
  [ "$bad" = 0 ] || for i in $(head -3 "$T/$1.bad"); do echo "-- run $i"; show "$T/$1-$i.log" 40; done; }
# related <label> <filter>
related() { local rc=0 t0=$SECONDS; bash scripts/ci/dotnet-test.sh "$P" "$C" "$F" "($2)&native!=true" 4 > "$T/$1.log" 2>&1 || rc=$?
  echo "@@RELATED $1 $C rc=$rc $((SECONDS-t0))s"; grep -E '(Passed|Failed)!' "$T/$1.log" | tr -s ' '; [ $rc = 0 ] || show "$T/$1.log" 120; }
revert() { git apply -R "scripts/ci/fix2/$1.patch" || { echo "@@REVERT FAILED $1"; exit 1; }; build "revert $1"; }
restore() { git apply "scripts/ci/fix2/$1.patch"; }
n() { local s="" x; for x in "$@"; do s="$s|FullyQualifiedName~$x"; done; echo "${s#|}"; }
. scripts/ci/fix2/parts.sh
echo "@@DONE $PART"
