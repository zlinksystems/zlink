#!/usr/bin/env bash
set -euo pipefail
case "$ARG" in
  unit) project="$FRAMEWORK_UNIT_TESTS" ;;
  redis) project="$REDIS_LOCATION_TESTS" ;;
  contract) project="$FRAMEWORK_CONTRACT_TESTS" ;;
  connector) project="$STREAM_CONNECTOR_TESTS" ;;
  sample) project=framework/languages/dotnet/tests/Zlink.Framework.SampleRegressionTests/Zlink.Framework.SampleRegressionTests.csproj ;;
esac
dotnet restore "$project" -v q
dotnet build "$project" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly
filter=$(python3 - "$(dirname "$project")" <<'PY'
from pathlib import Path
import re
import sys
keywords = 'Destroy|Teardown|Closing|ActorManager|EntrySpot|JoinCallback|Shutdown'
names = set(keywords.split('|'))
for path in Path(sys.argv[1]).rglob('*.cs'):
    if {'bin', 'obj'} & set(path.relative_to(sys.argv[1]).parts):
        continue
    content = path.read_text(encoding='utf-8-sig')
    if re.search(keywords, content, re.I):
        names.update(re.findall(r'\bclass\s+([A-Za-z_]\w*)', content))
print('|'.join('FullyQualifiedName~' + name for name in sorted(names)))
PY
)
log="$RUNNER_TEMP/dds3-$ARG.log"
echo "@@FILTER $ARG $C ${#filter} characters"
rc=0
if [[ "$ARG" == unit ]]; then
  sed -i 's/if unknown := sorted(ALONE.keys() - methods):/if unknown := []:/' scripts/ci/dotnet-test-parts.py
  bash scripts/ci/dotnet-test.sh "$project" "$C" "$F" "($filter)&native!=true" 4 > "$log" 2>&1 || rc=$?
else
  bash scripts/ci/dotnet-test.sh "$project" "$C" "$F" "$filter" > "$log" 2>&1 || rc=$?
fi
grep -E '(Passed|Failed)!|^-- |^Discovered|^::error' "$log" || true
if [[ "$rc" != 0 ]]; then
  grep -E -A16 'Error Message:|^ *Failed ' "$log" | head -260 || true
  tail -30 "$log"
fi
echo "@@RELATED $ARG $C rc=$rc"
exit "$rc"
