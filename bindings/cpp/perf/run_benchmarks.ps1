param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$ArgsList
)

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$Runner = Join-Path $ScriptDir "run_policy_bench.py"

& python $Runner --binding cpp --suite single @ArgsList
exit $LASTEXITCODE
