#!/usr/bin/env bash
set -euo pipefail
case "$ARG" in
  scheduling)
    dotnet restore "$SCHEDULING_REGRESSION_TESTS" -v q
    dotnet build "$SCHEDULING_REGRESSION_TESTS" -c "$C" -f "$F" --no-restore -v q -clp:ErrorsOnly
    bash scripts/ci/dotnet-run-check.sh "$SCHEDULING_REGRESSION_TESTS" "$C" "$F"
    exit 0 ;;
  capacity|deferred)
    git apply scripts/ci/dds3-scope.patch
    python3 - "$ARG" <<'PY'
from pathlib import Path
import sys
p=Path('framework/languages/dotnet/tests/Zlink.Framework.UnitTests/Runtime/ActorDestroyAcceptanceTests.cs')
s=p.read_text(encoding='utf-8-sig')
a=s.index('    public async Task Destroy_callers_share_the_accepted_result(')
b=s.index('    [Theory]',a)
chunk=s[a:b]
delete='true' if sys.argv[1]=='capacity' else 'false'
before=s[:a]
before=before[:before.rindex('    [Theory]')]+before[before.rindex('    [Theory]'):].replace(f'    [InlineData({delete})]\n','')
chunk=chunk.replace('''                        await Bounded(Task.WhenAll(owner, joined));''','''                        try
                        {
                            await Bounded(Task.WhenAll(owner, joined));
                        }
                        finally
                        {
                            System.IO.File.AppendAllText("runtime-evidence.txt",
                                $"started={owner.Status} joined={joined.Status} ownerError={owner.Exception?.GetBaseException().Message}\\n");
                        }''')
chunk=chunk.replace('''        await host.WaitForDestroyEndAsync();''','''        var terminal = host.WaitForDestroyEndAsync();
        try
        {
            await terminal;
        }
        finally
        {
            System.IO.File.AppendAllText("runtime-evidence.txt", $"terminal={terminal.Status}\\n");
        }''')
assert 'started={owner.Status}' in chunk and 'terminal={terminal.Status}' in chunk
p.write_text(before+chunk+s[b:], encoding='utf-8')
PY
    dotnet build "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" -v q -clp:ErrorsOnly
    rc=0
    dotnet test "$FRAMEWORK_UNIT_TESTS" -c "$C" -f "$F" --no-build --filter "FullyQualifiedName~Destroy_callers_share_the_accepted_result" --logger 'console;verbosity=normal' --blame-hang --blame-hang-timeout 2m -- RunConfiguration.TreatNoTestsAsError=true > "$RUNNER_TEMP/observed.log" 2>&1 || rc=$?
    grep -E -A12 '  Failed Zlink|Test Run Aborted|Error Message:|Test Run Successful' "$RUNNER_TEMP/observed.log" | head -65 || true
    find framework/languages/dotnet/tests/Zlink.Framework.UnitTests -name runtime-evidence.txt -exec cat {} +
    echo "@@CASE $ARG $rc"
    test "$rc" -ne 0
    find framework/languages/dotnet/tests/Zlink.Framework.UnitTests -name runtime-evidence.txt | grep -q .
    exit 0 ;;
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
