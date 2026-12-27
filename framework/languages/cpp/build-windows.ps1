[CmdletBinding()]
param(
    [string]$BuildDir,
    [string]$LocalPackageRoot,
    [string]$CorePackagePrefix,
    [string]$VcpkgInstalledDir,
    [ValidateSet("Debug", "Release", "RelWithDebInfo", "MinSizeRel")]
    [string]$Configuration = "Release",
    [ValidateRange(1, 64)]
    [int]$Parallel = 8,
    [string[]]$Target = @(),
    [switch]$IncludeTests,
    # Builds the product libraries and only the tests whose name matches this regular expression.
    [string]$OnlyTests = "",
    # In a build with tests, sources of up to this many KB compile together. 0 compiles each one alone.
    [ValidateRange(0, 4096)]
    [int]$BatchKB = 0,
    [switch]$Install
)

$ErrorActionPreference = "Stop"
Set-StrictMode -Version Latest

function Invoke-ZlinkCMake {
    param(
        [Parameter(Mandatory = $true)][string[]]$Arguments,
        [Parameter(Mandatory = $true)][string]$FailureMessage
    )
    $PreviousErrorActionPreference = $ErrorActionPreference
    try {
        # Windows PowerShell wraps legitimate CMake stderr warnings as
        # NativeCommandError records. The native exit code remains the verdict.
        $ErrorActionPreference = "Continue"
        & cmake @Arguments
        $CMakeExitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $PreviousErrorActionPreference
    }
    if ($CMakeExitCode -ne 0) {
        throw "$FailureMessage with exit code $CMakeExitCode."
    }
}

function Invoke-ZlinkCTest {
    param(
        [Parameter(Mandatory = $true)][string[]]$Arguments,
        [Parameter(Mandatory = $true)][string]$FailureMessage
    )
    $PreviousErrorActionPreference = $ErrorActionPreference
    try {
        $ErrorActionPreference = "Continue"
        & ctest @Arguments
        $CTestExitCode = $LASTEXITCODE
    } finally {
        $ErrorActionPreference = $PreviousErrorActionPreference
    }
    if ($CTestExitCode -ne 0) {
        throw "$FailureMessage with exit code $CTestExitCode."
    }
}

$CppRoot = $PSScriptRoot
. (Join-Path $CppRoot "windows-build-common.ps1")
$Inputs = Resolve-ZlinkCppWindowsBuildInputs -CppRoot $CppRoot -BuildDir $BuildDir `
    -LocalPackageRoot $LocalPackageRoot -CorePackagePrefix $CorePackagePrefix `
    -VcpkgInstalledDir $VcpkgInstalledDir
$CoreVersion = $Inputs.CoreVersion
$BindingVersion = $Inputs.BindingVersion
$FrameworkVersion = $Inputs.FrameworkVersion
$BuildDir = $Inputs.BuildDir
$LocalPackageRoot = $Inputs.LocalPackageRoot
$CorePrefix = $Inputs.CorePackagePrefix
$CppPrefix = $Inputs.CppPackagePrefix
$VcpkgInstalledDir = $Inputs.VcpkgInstalledDir
if (Test-Path (Join-Path $BuildDir "CMakeCache.txt") -PathType Leaf) {
    $GeneratorEntry = Select-String -LiteralPath (Join-Path $BuildDir "CMakeCache.txt") `
        -Pattern '^CMAKE_GENERATOR:INTERNAL=(.*)$' | Select-Object -First 1
    if ($GeneratorEntry -and $GeneratorEntry.Matches[0].Groups[1].Value -ne "Ninja") {
        throw "Build directory '$BuildDir' uses a non-Ninja CMake generator; remove it or specify a new -BuildDir."
    }
}
foreach ($Prefix in @($CorePrefix, $CppPrefix)) {
    if (-not (Test-Path $Prefix)) {
        throw "Missing local package: $Prefix. Publish Core and the C++ binding locally first."
    }
}
if (-not (Test-Path $VcpkgInstalledDir)) {
    throw "Missing vcpkg installed tree: $VcpkgInstalledDir"
}

$CoreCMakeDir = Join-Path $CorePrefix "lib/cmake/zlink"
$CoreConfigPath = Join-Path $CoreCMakeDir "zlinkConfig.cmake"
$CoreConfigVersionPath = Join-Path $CoreCMakeDir "zlinkConfigVersion.cmake"
$CoreConfigExists = Test-Path $CoreConfigPath -PathType Leaf
$CoreConfigVersionExists = Test-Path $CoreConfigVersionPath -PathType Leaf
if ($CoreConfigExists -ne $CoreConfigVersionExists) {
    throw "Core CMake package metadata is incomplete: $CoreCMakeDir"
}
if (-not $CoreConfigExists) {
    foreach ($RequiredPath in @("include/zlink.h", "bin/zlink.dll", "lib/zlink.lib")) {
        if (-not (Test-Path (Join-Path $CorePrefix $RequiredPath) -PathType Leaf)) {
            throw "Core release package is missing $RequiredPath`: $CorePrefix"
        }
    }
    New-Item -ItemType Directory -Force -Path $CoreCMakeDir | Out-Null
    $CoreConfig = @'
get_filename_component(ZLINK_CORE_PACKAGE_PREFIX "${CMAKE_CURRENT_LIST_DIR}/../../.." ABSOLUTE)
if(NOT TARGET libzlink)
  add_library(libzlink SHARED IMPORTED)
  set_target_properties(libzlink PROPERTIES
    IMPORTED_LOCATION "${ZLINK_CORE_PACKAGE_PREFIX}/bin/zlink.dll"
    IMPORTED_IMPLIB "${ZLINK_CORE_PACKAGE_PREFIX}/lib/zlink.lib"
    INTERFACE_INCLUDE_DIRECTORIES "${ZLINK_CORE_PACKAGE_PREFIX}/include")
  foreach(_zlink_config IN ITEMS DEBUG RELEASE RELWITHDEBINFO MINSIZEREL)
    set_property(TARGET libzlink APPEND PROPERTY IMPORTED_CONFIGURATIONS "${_zlink_config}")
    set_target_properties(libzlink PROPERTIES
      IMPORTED_LOCATION_${_zlink_config} "${ZLINK_CORE_PACKAGE_PREFIX}/bin/zlink.dll"
      IMPORTED_IMPLIB_${_zlink_config} "${ZLINK_CORE_PACKAGE_PREFIX}/lib/zlink.lib")
  endforeach()
endif()
set(zlink_FOUND TRUE)
'@
    $CoreConfigVersion = @"
set(PACKAGE_VERSION `"$CoreVersion`")
if(PACKAGE_FIND_VERSION VERSION_EQUAL PACKAGE_VERSION)
  set(PACKAGE_VERSION_EXACT TRUE)
  set(PACKAGE_VERSION_COMPATIBLE TRUE)
else()
  set(PACKAGE_VERSION_COMPATIBLE FALSE)
endif()
"@
    $Utf8NoBom = [Text.UTF8Encoding]::new($false)
    [IO.File]::WriteAllText($CoreConfigPath, $CoreConfig, $Utf8NoBom)
    [IO.File]::WriteAllText($CoreConfigVersionPath, $CoreConfigVersion, $Utf8NoBom)
}

# Loads VSINSTALLDIR, whose vcpkg is the default.
Import-ZlinkMsvcEnvironment
$VcpkgRoot = if ($env:VCPKG_ROOT) { $env:VCPKG_ROOT } else { Join-Path $env:VSINSTALLDIR "VC/vcpkg" }
$Toolchain = Join-Path $VcpkgRoot "scripts/buildsystems/vcpkg.cmake"
if (-not (Test-Path $Toolchain)) {
    throw "vcpkg toolchain was not found at $Toolchain. Set VCPKG_ROOT or install vcpkg with Visual Studio 2022."
}

if ($IncludeTests -and $Install) {
    throw "-IncludeTests enables test probes; use a separate build without -IncludeTests to install."
}
if ($BatchKB -gt 0 -and -not $IncludeTests) {
    throw "-BatchKB needs -IncludeTests."
}
if ($OnlyTests) {
    if (-not $IncludeTests) {
        throw "-OnlyTests needs -IncludeTests."
    }
    if ($Target.Count -gt 0) {
        throw "Give -OnlyTests or -Target, not both."
    }
    $Target = @("zlink_framework", "zlink_http_client", "zlink_stream_connector", "zlink_cpp_picked_tests")
}
$InstallEnabled = if ($IncludeTests) { "OFF" } else { "ON" }
$TestsEnabled = if ($IncludeTests) { "ON" } else { "OFF" }

$ConfigureArguments = @(
    "-S", $CppRoot, "-B", $BuildDir, "-G", "Ninja", "-DCMAKE_BUILD_TYPE=$Configuration",
    # Without a name CMake takes the first compiler on PATH, which can be MinGW.
    "-DCMAKE_C_COMPILER=cl", "-DCMAKE_CXX_COMPILER=cl",
    "-DCMAKE_TOOLCHAIN_FILE=$Toolchain",
    "-DVCPKG_INSTALLED_DIR=$VcpkgInstalledDir",
    "-DVCPKG_TARGET_TRIPLET=x64-windows",
    "-DVCPKG_MANIFEST_MODE=OFF",
    "-DZLINK_FRAMEWORK_CPP_USE_SYSTEM_BOOST=ON",
    "-Dzlink_DIR=$CoreCMakeDir",
    "-DCMAKE_CXX_FLAGS=/EHsc /utf-8 /bigobj /DNOMINMAX /DWIN32_LEAN_AND_MEAN /D_WIN32_WINNT=0x0A00",
    # /Ob1 expands functions declared inline. Their copies in every object made the objects half
    # again as large and the link of each program almost twice as long; compiling takes 6% longer.
    "-DCMAKE_CXX_FLAGS_RELEASE=/Od /Ob1 /DNDEBUG",
    "-DZLINK_FRAMEWORK_CPP_LOCAL_PACKAGE_ROOT=$LocalPackageRoot",
    "-DZLINK_FRAMEWORK_CPP_LOCAL_ZLINK_CORE_PREFIX=$CorePrefix",
    "-DZLINK_FRAMEWORK_CPP_ZLINK_CORE_VERSION=$CoreVersion",
    "-DZLINK_FRAMEWORK_CPP_ZLINK_CPP_VERSION=$BindingVersion",
    "-DZLINK_FRAMEWORK_CPP_BUILD_TESTS=$TestsEnabled",
    "-DZLINK_FRAMEWORK_CPP_SHARED=OFF",
    "-DZLINK_FRAMEWORK_CPP_TEST_PROBES=$TestsEnabled",
    # Without the issuer the connect token tests are replaced by one that reports a skip.
    "-DZLINK_FRAMEWORK_CPP_REQUIRE_UDP_ISSUER=$TestsEnabled",
    "-DZLINK_FRAMEWORK_CPP_BUILD_FOUNDATION_TESTS=$TestsEnabled",
    # Always given, so that a build without -OnlyTests clears the value an earlier one left in the cache.
    # The same for -BatchKB.
    "-DZLINK_FRAMEWORK_CPP_ONLY_TESTS=$OnlyTests",
    "-DZLINK_FRAMEWORK_CPP_BATCH_KB=$BatchKB",
    "-DZLINK_FRAMEWORK_CPP_BUILD_SAMPLES=ON",
    "-DZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=$InstallEnabled"
)
if ($IncludeTests) {
    # Without /DEBUG the linker folds equal functions and drops unused ones by default. Nobody ships
    # the test programs, and that took half of every link.
    $ConfigureArguments += "-DCMAKE_EXE_LINKER_FLAGS_RELEASE=/INCREMENTAL:NO /OPT:NOREF /OPT:NOICF"
}
Invoke-ZlinkCMake -FailureMessage "C++ Framework configure failed" -Arguments $ConfigureArguments

if ($Target.Count -gt 0) {
    $BuildArguments = @(
        "--build", $BuildDir, "--parallel", "$Parallel", "--target"
    ) + $Target
    Invoke-ZlinkCMake -FailureMessage "C++ Framework target build failed" -Arguments $BuildArguments
} else {
    # The default build includes every sample. Check that it leaves none out.
    $SampleTargets = @(Get-ZlinkCppWindowsSampleTargets)
    $DefaultBuild = @(& cmake --build $BuildDir -- -t commands all) -join "`n"
    if ($LASTEXITCODE -ne 0) {
        throw "Listing the default build failed with exit code $LASTEXITCODE."
    }
    # An executable can have another name than its target, but the object folder never does.
    $MissingSamples = @($SampleTargets | Where-Object { -not $DefaultBuild.Contains("\CMakeFiles\$_.dir\") })
    if ($MissingSamples.Count -gt 0) {
        throw "The default build leaves out these samples: $($MissingSamples -join ', ')"
    }
    Invoke-ZlinkCMake -FailureMessage "C++ Framework build failed" -Arguments @(
        "--build", $BuildDir, "--parallel", "$Parallel"
    )
}

if ($IncludeTests) {
    # Keep the full test build static: test probes include thread-local symbols
    # that are intentionally not exported across the DLL boundary. Validate the
    # no-probe DLL lifecycle path in an independent build tree instead.
    $DllBuildDir = "$BuildDir-dll-lifecycle"
    $DllConfigureArguments = @($ConfigureArguments | Where-Object {
        $_ -notlike "-DZLINK_FRAMEWORK_CPP_SHARED=*" -and
        $_ -notlike "-DZLINK_FRAMEWORK_CPP_TEST_PROBES=*" -and
        $_ -notlike "-DZLINK_FRAMEWORK_CPP_ONLY_TESTS=*" -and
        $_ -notlike "-DZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=*"
    })
    $DllBuildArgument = [Array]::IndexOf($DllConfigureArguments, "-B")
    if ($DllBuildArgument -lt 0) {
        throw "The DLL lifecycle configure command has no build directory argument."
    }
    $DllConfigureArguments[$DllBuildArgument + 1] = $DllBuildDir
    $DllConfigureArguments += @(
        "-DZLINK_FRAMEWORK_CPP_SHARED=ON",
        "-DZLINK_FRAMEWORK_CPP_TEST_PROBES=OFF",
        "-DZLINK_FRAMEWORK_CPP_ONLY_TESTS=test_cpp_framework_dispatch_executor_lifecycle",
        "-DZLINK_FRAMEWORK_CPP_INSTALL_FRAMEWORK=OFF"
    )
    Invoke-ZlinkCMake -FailureMessage "C++ Framework DLL lifecycle configure failed" `
        -Arguments $DllConfigureArguments
    Invoke-ZlinkCMake -FailureMessage "C++ Framework DLL lifecycle build failed" -Arguments @(
        "--build", $DllBuildDir, "--parallel", "$Parallel", "--target",
        "zlink_framework", "test_cpp_framework_dispatch_executor_lifecycle"
    )
    Invoke-ZlinkCTest -FailureMessage "C++ Framework DLL lifecycle test failed" -Arguments @(
        "--test-dir", $DllBuildDir, "--output-on-failure", "-R",
        "^test_cpp_framework_dispatch_executor_(lifecycle|process_exit|process_exit_after_host)$"
    )
}

if ($Install) {
    $InstallPrefix = Join-Path $LocalPackageRoot "install/zlink-framework-cpp/$FrameworkVersion"
    Invoke-ZlinkCMake -FailureMessage "C++ Framework install failed" -Arguments @(
        "--install", $BuildDir, "--prefix", $InstallPrefix
    )
    Write-Host "C++ Framework install result=passed prefix=$InstallPrefix"
}

if ($Target.Count -gt 0) {
    Write-Host "C++ Framework build result=passed configuration=$Configuration targets=$($Target.Count) buildDir=$BuildDir"
} else {
    Write-Host "C++ Framework build result=passed configuration=$Configuration samples=$($SampleTargets.Count) buildDir=$BuildDir"
}
