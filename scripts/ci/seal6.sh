#!/usr/bin/env bash
# Temporary: how often does a late relocation target block, and how late does this runner wake a waiter?
set +e -uo pipefail
export ZLINK_DEBUG_FRAMEWORK_SPOT_DISCOVERY=1 L="$RUNNER_TEMP/seal6"; mkdir -p "$L"
dotnet build "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly || { echo "@@BUILD_FAIL"; exit 1; }
sysctl -n hw.ncpu
lane() { local i; for i in $(seq 1 "$ROUNDS"); do
  export SEAL6_LOG="$L/$1-$i.dbg" SEAL6_DL="$L/none"
  dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --filter "FullyQualifiedName~Relocated_host_allows_late_relocation_target" \
    -- RunConfiguration.TreatNoTestsAsError=true > "$L/$1-$i.log" 2>&1
  echo "$1-$i rc=$?" >> "$L/rc.txt"; done; }
for n in 1 2 3 4; do lane $n & done; wait
echo "@@SEAL cases passed=$(cat "$L"/*.log | grep -E '^ *(Passed|Failed)! ' | sed -E 's/.*Passed: +([0-9]+).*/\1/' | awk '{s+=$1}END{print s+0}') failed=$(cat "$L"/*.log | grep -E '^ *(Passed|Failed)! ' | sed -E 's/.*Failed: +([0-9]+),.*/\1/' | awk '{s+=$1}END{print s+0}') runs=$(wc -l < "$L/rc.txt")"
cat "$L"/*.dbg | grep -oE '@@second-end.*Outcome = [A-Za-z]+, Reason = [A-Za-z]+' | sed -E 's/.*(Outcome.*)/\1/' | sort | uniq -c
for i in $(seq 1 30); do export SEAL6_LOG="$L/dl.dbg" SEAL6_DL="$L/dl.txt"
  dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --filter "FullyQualifiedName~BackpressuredRequest_ExpiresAtOriginalAbsoluteDeadlineEvenWhenAdmittedLate" > "$L/dl.log" 2>&1; done
echo "@@DEADLINE"; cat "$L/dl.txt"
for r in $(grep -v 'rc=0' "$L/rc.txt" | cut -d' ' -f1 | head -6); do echo "@@FAIL $r"; grep -E -A6 'Error Message' "$L/$r.log" | head -20
  n=$(grep -n '@@second-end.*Blocked' "$L/$r.dbg" | head -1 | cut -d: -f1); s=$(grep -n '@@second-start' "$L/$r.dbg" | cut -d: -f1 | awk -v n="${n:-0}" '$1<n' | tail -1)
  [ -n "$n" ] && sed -n "$((s-60>0?s-60:1)),${n}p" "$L/$r.dbg" | cut -c1-420 | awk '{k=substr($0,14)} k!=p{print} {p=k}' | head -170; done
exit 0
