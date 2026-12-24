param([string]$Version, [string]$Core = "", [int]$Minutes = 25)
$ErrorActionPreference = "Stop"
$env:DOTNET_CLI_TELEMETRY_OPTOUT = 1; $env:DOTNET_NOLOGO = 1
$out = Join-Path $env:RUNNER_TEMP "timing"; $cdb = "C:\Program Files (x86)\Windows Kits\10\Debuggers\x64\cdb.exe"
Write-Host "cpus $env:NUMBER_OF_PROCESSORS, debugger $(Test-Path $cdb)"
$src = Join-Path $env:RUNNER_TEMP "src"; New-Item -ItemType Directory $src | Out-Null; Copy-Item "$PSScriptRoot/*" $src  # outside the repository: its build settings do not apply
dotnet build "$src/timing.csproj" -c Release "-p:ZV=$Version" -o $out -v q; if ($LASTEXITCODE -ne 0) { exit 1 }
if ($Core) { Copy-Item "$Core/*" "$out/runtimes/win-x64/native/" -Force }
$tool = Join-Path $env:RUNNER_TEMP "tool"; dotnet tool install dotnet-dump --tool-path $tool | Select-Object -Last 1
$symbols = "$out\runtimes\win-x64\native"; $env:COUNT = 10000; $env:STACKS = 2; $end = (Get-Date).AddMinutes($Minutes); $n = 0
while ((Get-Date) -lt $end) {
  $n++; Write-Host "== run $n $((Get-Date).ToUniversalTime().ToString('HH:mm:ss'))"
  dotnet "$out\timing.dll"; Write-Host "exit=$LASTEXITCODE"
  foreach ($d in Get-ChildItem ([IO.Path]::GetTempPath()) -Filter "stacks-*.dmp") {
    Write-Host "== stacks $($d.Name) $([math]::Round($d.Length / 1MB)) MB"
    if (Test-Path $cdb) { & $cdb -z $d.FullName -y $symbols -lines -c ".lines -e; !runaway 7; ~*kn 40; q" 2>&1 | Select-Object -First 2500 }
    Write-Host "== managed"; & "$tool\dotnet-dump.exe" analyze $d.FullName -c "threadpool" -c "clrthreads" -c "clrstack -all" -c "exit" 2>&1 | Select-Object -First 1500
    Remove-Item $d.FullName
  }
}
exit 0
