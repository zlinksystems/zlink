# SPDX-License-Identifier: MPL-2.0
param([Parameter(Mandatory)][string] $Prefix)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

foreach ($file in 'bin/zlink.dll', 'bin/zlinkquic.dll', 'lib/zlinkquic.lib',
    'bin/zlink_quic_client.dll', 'lib/zlink_quic_client.lib', 'include/zlink_quic_client.h',
    'share/licenses/zlink_quic_client/NOTICE') {
    if (!(Test-Path "$Prefix/$file" -PathType Leaf)) { throw "Missing $Prefix/$file" }
}
$deps = dumpbin /dependents "$Prefix/bin/zlink.dll" | Out-String
$quicDeps = dumpbin /dependents "$Prefix/bin/zlinkquic.dll" | Out-String
$binary = [Text.Encoding]::ASCII.GetString([IO.File]::ReadAllBytes("$Prefix/bin/zlinkquic.dll"))
$expectedPaths = @{
    MODULESDIR = 'C:/Program Files/Common Files/SSL/ossl-modules'
    ENGINESDIR = 'C:/Program Files/Common Files/SSL/engines-3'
}
foreach ($name in $expectedPaths.Keys) {
    $pattern = [regex]::Escape($name) + ': "([^"]+)"'
    $paths = @([regex]::Matches($binary, $pattern) | ForEach-Object { $_.Groups[1].Value } |
        Sort-Object -Unique)
    if ($paths.Count -ne 1 -or $paths[0] -cne $expectedPaths[$name]) {
        throw "Unexpected OpenSSL $name in zlinkquic.dll: $($paths -join ', ')"
    }
}
if ($deps -notmatch '(?im)^\s*zlinkquic\.dll\s*$') { throw 'Core must import zlinkquic.dll' }
if ("$deps$quicDeps" -match '(?im)^\s*msquic\.dll\s*$' -or
    (Get-ChildItem $Prefix -Recurse -File -Filter 'msquic.dll')) {
    throw 'The release must use the Zlink-specific DLL name'
}
if ($quicDeps -match '(?im)^\s*(libssl|libcrypto)\S*\.dll\s*$') {
    throw 'zlinkquic.dll must link OpenSSL statically'
}

# The packaged client exports exactly the C ABI of the packaged header and links OpenSSL statically.
$header = (Get-Content "$Prefix/include/zlink_quic_client.h" -Raw) -replace '(?s)/\*.*?\*/', ''
[string[]] $abi = [regex]::Matches($header, 'zlink_quic_\w+(?=\s*\()') | ForEach-Object Value | Select-Object -Unique
[Array]::Sort($abi, [StringComparer]::Ordinal)
$symbols = New-TemporaryFile
try {
    Set-Content $symbols $abi
    cmake '-Ddumpbin=dumpbin' "-Dlibrary=$Prefix/bin/zlink_quic_client.dll" "-Dsymbols=$symbols" `
        -P "$PSScriptRoot/../../quic-client/check-symbols-win.cmake"
} finally {
    Remove-Item $symbols
}
Write-Host 'Verified Windows QUIC release: Core imports zlinkquic.dll, and it and the client link OpenSSL statically'
