# SPDX-License-Identifier: MPL-2.0
param([Parameter(Mandatory)][string] $Prefix)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true

foreach ($file in 'bin/zlink.dll', 'bin/zlinkquic.dll', 'lib/zlinkquic.lib') {
    if (!(Test-Path "$Prefix/$file" -PathType Leaf)) { throw "Missing $Prefix/$file" }
}
$deps = dumpbin /dependents "$Prefix/bin/zlink.dll" | Out-String
$quicDeps = dumpbin /dependents "$Prefix/bin/zlinkquic.dll" | Out-String
if ($deps -notmatch '(?im)^\s*zlinkquic\.dll\s*$') { throw 'Core must import zlinkquic.dll' }
if ("$deps$quicDeps" -match '(?im)^\s*msquic\.dll\s*$' -or
    (Get-ChildItem $Prefix -Recurse -File -Filter 'msquic.dll')) {
    throw 'The release must use the Zlink-specific DLL name'
}
if ($quicDeps -match '(?im)^\s*(libssl|libcrypto)\S*\.dll\s*$') {
    throw 'zlinkquic.dll must link OpenSSL statically'
}
Write-Host 'Verified Windows QUIC release: Core imports zlinkquic.dll and its OpenSSL is static'
