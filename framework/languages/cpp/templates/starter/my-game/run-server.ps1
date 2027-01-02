$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
Set-StrictMode -Version Latest
$root = $PSScriptRoot
. (Join-Path $root 'scripts/run-helpers.ps1')
Initialize-Console

if ($args.Count -gt 1) { throw 'Usage: ./run-server.ps1 [single|session|room|api]' }
Assert-NoRunningServer
Write-Host 'Preparing: building the server (the first run downloads the Framework prebuilt)...'
Build-Local
Write-Host 'Build complete. Starting server...'
if ($args.Count -eq 1 -and $args[0] -cne 'single') {
    $name = if ($IsWindows) { 'my-game-server.exe' } else { 'my-game-server' }
    & (Join-Path $root "build/bin/$name") @args
} else {
    & (Get-Runner) --root $root --serve
}
exit $LASTEXITCODE
