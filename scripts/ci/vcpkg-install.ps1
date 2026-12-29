if ([string]::IsNullOrWhiteSpace($env:RUNNER_NAME)) {
    throw "RUNNER_NAME is required"
}
# Hosted runner names contain spaces ("GitHub Actions 1000060908"); OpenSSL's
# configure fails under a path with spaces, so keep only path-safe characters.
$runnerDir = $env:RUNNER_NAME -replace '[^A-Za-z0-9._-]', '_'
$sha256 = [System.Security.Cryptography.SHA256]::Create()
try {
    $runnerHash = ([BitConverter]::ToString($sha256.ComputeHash([Text.Encoding]::UTF8.GetBytes($runnerDir)))).Replace("-", "").Substring(0, 8).ToLowerInvariant()
} finally {
    $sha256.Dispose()
}
$workRoot = Join-Path $env:USERPROFILE ".zv/$runnerHash"
$env:VCPKG_DEFAULT_BINARY_CACHE = Join-Path $env:USERPROFILE ".cache/zlink/vcpkg-binary"
$buildtrees = Join-Path $workRoot "b"
$packages = Join-Path $workRoot "p"
$downloads = Join-Path $workRoot "d"
New-Item -ItemType Directory -Force -Path $buildtrees, $packages, $downloads, $env:VCPKG_DEFAULT_BINARY_CACHE | Out-Null
if ($env:VCPKG_BINARY_SOURCES) {
    $env:VCPKG_BINARY_SOURCES += ";files,$($env:VCPKG_DEFAULT_BINARY_CACHE),readwrite"
}
& (Join-Path $env:VCPKG_ROOT "vcpkg.exe") install `
    "--x-buildtrees-root=$buildtrees" "--x-packages-root=$packages" "--downloads-root=$downloads" @args
exit $LASTEXITCODE
