# SPDX-License-Identifier: MPL-2.0
[CmdletBinding()]
param(
    [string] $BuildDir = 'build-win-x64',
    [string] $DistDir = 'core/dist/windows-x64',
    [int] $Jobs = [Environment]::ProcessorCount
)

$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$repo = (Resolve-Path "$PSScriptRoot/../../..").Path
if (!$env:QUIC_OPENSSL_PREFIX -or !$env:OPENSSL_ROOT_DIR) {
    throw 'Set QUIC_OPENSSL_PREFIX (pinned static OpenSSL) and OPENSSL_ROOT_DIR (Core TLS) before building.'
}

cmake -S "$repo/core" -B $BuildDir -G 'Visual Studio 17 2022' -A x64 `
    -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED=ON -DBUILD_STATIC=ON -DBUILD_TESTS=OFF -DZLINK_CXX_STANDARD=17 `
    "-DOPENSSL_ROOT_DIR=$env:OPENSSL_ROOT_DIR" -DZLINK_CMAKECONFIG_INSTALL_DIR=lib/cmake/zlink `
    -DZLINK_WITH_QUIC_SERVER=ON "-DZLINK_QUIC_OPENSSL_ROOT=$env:QUIC_OPENSSL_PREFIX"
cmake --build $BuildDir --config Release --parallel $Jobs
cmake --install $BuildDir --config Release --prefix $DistDir

$clientBuild = "$BuildDir-client"
cmake -S "$repo/core" -B $clientBuild -G 'Visual Studio 17 2022' -A x64 `
    -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED=ON -DBUILD_STATIC=OFF -DBUILD_TESTS=OFF -DZLINK_CXX_STANDARD=17 `
    "-DOPENSSL_ROOT_DIR=$env:OPENSSL_ROOT_DIR" -DZLINK_WITH_QUIC_SERVER=OFF
cmake --build $clientBuild --config Release --parallel $Jobs --target libzlink
$clientDir = New-Item -ItemType Directory -Path "$DistDir/share/zlink/client" -Force
Copy-Item "$clientBuild/bin/Release/zlink.dll" $clientDir.FullName -Force

$pdb = Join-Path $BuildDir 'bin/Release/zlink.pdb'
if (Test-Path $pdb) { Copy-Item $pdb "$DistDir/bin" -Force }
Get-ChildItem "$env:OPENSSL_ROOT_DIR/bin" -File | Where-Object Name -Match '^lib(ssl|crypto)-.*\.dll$' |
    Copy-Item -Destination "$DistDir/bin" -Force

& "$PSScriptRoot/verify-release-quic.ps1" $DistDir
