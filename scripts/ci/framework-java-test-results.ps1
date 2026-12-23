[CmdletBinding()]
param(
    # summarize: the results of one machine; -InputPath is framework/languages/java.
    # merge:     the results of every machine of -Platform; -InputPath holds the downloaded
    #            framework-java-results-<platform>-<group> artifacts.
    # compare:   the merged summaries of -Platforms under -InputPath, each against the first platform.
    [Parameter(Mandatory = $true)]
    [ValidateSet("summarize", "merge", "compare")]
    [string]$Mode,

    [Parameter(Mandatory = $true)]
    [string]$InputPath,

    [Parameter(Mandatory = $true)]
    [string]$OutputPath,

    [string]$Platform = "",

    [string[]]$Platforms = @(),

    # The group (scripts/ci/framework-java-test.sh) whose results summarize reads.
    [string]$Group = "all",

    [int]$MinimumTests = 1,

    # What must have results, as "<group> :<module>:<task>" (framework-java-test.sh --tasks).
    # Without it, only the counts are written.
    [string[]]$ExpectedTasks = @()
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# An empty list means the caller failed to list the tasks, and would skip every completeness check.
if ($ExpectedTasks.Count -eq 0 -and ($Mode -eq "merge" -or $PSBoundParameters.ContainsKey("ExpectedTasks"))) {
    throw "-ExpectedTasks is empty"
}

# Gradle counts a skipped test as a pass. These suites must run without a skip where the workflow
# provides what they need (task, class, exact test count or 0): the UDP issuer on Linux and macOS,
# PostgreSQL on Linux.
$requiredIssuerSuites = @(
    @("zlink-framework-core:test", "systems.zlink.framework.runtime.streams.ZLinkStreamConnectTokenOptionsTest", 0),
    @("zlink-framework-core:test", "systems.zlink.framework.runtime.streams.ZLinkStreamConnectTokenSettlementTest", 0),
    @("zlink-framework-core:test", "systems.zlink.framework.runtime.streams.ZLinkStreamConnectTokenSpentKeyTest", 0),
    @("zlink-framework-core:test", "systems.zlink.framework.runtime.streams.ZLinkStreamConnectTokenValidationTest", 0),
    @("zlink-framework-core:integrationTest", "systems.zlink.framework.runtime.streams.ZLinkStreamConnectTokenTlsWssIntegrationTest", 0)
)
$requiredPostgresSuites = @(
    @("zlink-framework-locations-postgresql:test", "systems.zlink.framework.locations.postgresql.PostgresqlFailoverTest", 5),
    @("zlink-framework-locations-postgresql:test", "systems.zlink.framework.locations.postgresql.PostgresqlSnapshotLifetimeTest", 0)
)
$noSkipLinuxTasks = @("zlink-framework-locations-postgresql:test")
# Needs an etcd server, which no machine of this workflow has. Every other task runs a test on Linux.
$idleLinuxTasks = @("zlink-framework-locations-etcd:integrationTest")

function Write-Utf8File([string]$Path, [string[]]$Lines) {
    $parent = Split-Path -Parent $Path
    if (-not [string]::IsNullOrWhiteSpace($parent)) {
        New-Item -ItemType Directory -Path $parent -Force | Out-Null
    }
    [IO.File]::WriteAllLines(
        [IO.Path]::GetFullPath($Path),
        $Lines,
        [Text.UTF8Encoding]::new($false))
}

function Get-TestIdentity($TestCase) {
    $className = [string]$TestCase.classname
    $testName = [string]$TestCase.name
    if ([string]::IsNullOrWhiteSpace($className)) {
        return $testName
    }
    return "$className.$testName"
}

# One entry per JUnit XML below <Root>/<module>/build/test-results/<task>. The class comes from the
# XML: Gradle shortens long file names.
function Read-Suites([string]$Root, [string]$Group) {
    $resultRoots = @(Get-ChildItem -Path (Join-Path $Root "*/build/test-results") -Directory -ErrorAction SilentlyContinue)
    foreach ($resultRoot in $resultRoots) {
        $module = $resultRoot.Parent.Parent.Name
        foreach ($xmlFile in @(Get-ChildItem -LiteralPath $resultRoot.FullName -Filter "*.xml" -File -Recurse -Force)) {
            [xml]$document = Get-Content -LiteralPath $xmlFile.FullName -Raw
            $suite = $document.SelectSingleNode("/testsuite")
            if ($null -eq $suite) {
                throw "JUnit XML does not have a testsuite root: $($xmlFile.FullName)"
            }
            $start = [DateTimeOffset]::Parse(
                $suite.GetAttribute("timestamp"),
                [Globalization.CultureInfo]::InvariantCulture,
                [Globalization.DateTimeStyles]::AssumeUniversal)
            $seconds = [double]::Parse($suite.GetAttribute("time"), [Globalization.CultureInfo]::InvariantCulture)
            [pscustomobject]@{
                Group = $Group
                Task = "${module}:$($xmlFile.Directory.Name)"
                Class = $suite.GetAttribute("name")
                Tests = [int]$suite.GetAttribute("tests")
                Failures = [int]$suite.GetAttribute("failures") + [int]$suite.GetAttribute("errors")
                Skipped = [int]$suite.GetAttribute("skipped")
                Start = $start
                End = $start.AddSeconds($seconds)
                FailedTests = @($suite.SelectNodes("testcase[failure or error]") | ForEach-Object { Get-TestIdentity $_ })
                SkippedTests = @($suite.SelectNodes("testcase[skipped]") | ForEach-Object { Get-TestIdentity $_ })
            }
        }
    }
}

# What is wrong with a complete set of results, as messages.
function Find-Problems([object[]]$Suites) {
    foreach ($repeated in @($Suites | Group-Object { "$($_.Task) $($_.Class)" } | Where-Object Count -gt 1)) {
        "$($repeated.Name) has results from more than one machine: $(($repeated.Group.Group | Sort-Object) -join ', ')"
    }

    foreach ($expected in $ExpectedTasks) {
        $group, $task = $expected.Split(" ")
        $task = $task.TrimStart(":")
        if (@($Suites | Where-Object { $_.Group -eq $group -and $_.Task -eq $task }).Count -eq 0) {
            "$task has no results from group $group"
        }
    }

    $requiredSuites = @()
    if ($Platform -notlike "win-*") { $requiredSuites += $requiredIssuerSuites }
    if ($Platform -like "linux-*") { $requiredSuites += $requiredPostgresSuites }
    foreach ($required in $requiredSuites) {
        $task, $class, $tests = $required
        $suite = @($Suites | Where-Object { $_.Task -eq $task -and $_.Class -eq $class })
        if ($suite.Count -eq 0) {
            "$class did not run"
        }
        elseif ($suite[0].Skipped -ne 0) {
            "$class skipped $($suite[0].Skipped) tests"
        }
        elseif ($tests -ne 0 -and $suite[0].Tests -ne $tests) {
            "$class ran $($suite[0].Tests) tests; expected $tests"
        }
    }
    if ($Platform -like "linux-*") {
        foreach ($task in @($Suites | Group-Object Task)) {
            $ran = ($task.Group | Measure-Object Tests -Sum).Sum - ($task.Group | Measure-Object Skipped -Sum).Sum
            if ($ran -eq 0 -and $task.Name -notin $idleLinuxTasks) {
                "$($task.Name) skipped all of its tests"
            }
        }
        foreach ($suite in @($Suites | Where-Object { $_.Task -in $noSkipLinuxTasks -and $_.Skipped -ne 0 })) {
            "$($suite.Class) skipped $($suite.Skipped) tests"
        }
    }
}

function Write-Summary([object[]]$Suites) {
    if ([string]::IsNullOrWhiteSpace($Platform)) {
        throw "-Platform is required in $Mode mode"
    }
    if ($MinimumTests -lt 1) {
        throw "-MinimumTests must be at least 1"
    }

    if ($Suites.Count -eq 0) {
        throw "No Framework Java test results for $Platform below $InputPath"
    }

    $testCount = [int]($Suites | Measure-Object Tests -Sum).Sum
    $failureCount = [int]($Suites | Measure-Object Failures -Sum).Sum
    $skippedCount = [int]($Suites | Measure-Object Skipped -Sum).Sum
    $failedTests = @($Suites | ForEach-Object { $_.FailedTests } | Sort-Object -Unique)
    $groups = @($Suites | Group-Object Group | Sort-Object Name | ForEach-Object {
        $span = ($_.Group | Measure-Object End -Maximum).Maximum - ($_.Group | Measure-Object Start -Minimum).Minimum
        [ordered]@{
            group = $_.Name
            tests = [int]($_.Group | Measure-Object Tests -Sum).Sum
            skipped = [int]($_.Group | Measure-Object Skipped -Sum).Sum
            seconds = [int]$span.TotalSeconds
        }
    })
    $problems = @(if ($ExpectedTasks.Count -gt 0) { Find-Problems $Suites })
    # macOS machines have no Docker, so the tests that need Redis or PostgreSQL skip there. Name them: Gradle
    # counts them as passed.
    $skippedTests = @(if ($Platform -like "macos-*" -and $ExpectedTasks.Count -gt 0) {
        $Suites | ForEach-Object { $_.SkippedTests } | Sort-Object
    })
    if ($testCount -lt $MinimumTests) {
        $problems += "$Platform executed $testCount tests; expected at least $MinimumTests"
    }

    $summary = [ordered]@{
        platform = $Platform
        tests = $testCount
        failures = $failureCount
        skipped = $skippedCount
        groups = $groups
        failedTests = $failedTests
    }
    $summaryJson = ($summary | ConvertTo-Json -Depth 4) + [Environment]::NewLine
    Write-Utf8File -Path (Join-Path $OutputPath "summary.json") -Lines @($summaryJson)

    $report = @(
        "platform=$Platform",
        "tests=$testCount",
        "failures=$failureCount",
        "skipped=$skippedCount",
        "minimum_tests=$MinimumTests"
    ) + @($groups | ForEach-Object {
        "group=$($_.group) tests=$($_.tests) skipped=$($_.skipped) first_start_to_last_end_seconds=$($_.seconds)"
    }) + @("failed_tests:") + @($failedTests | ForEach-Object { "- $_" }) `
        + @(if ($skippedTests.Count -gt 0) { "skipped_tests:"; $skippedTests | ForEach-Object { "- $_" } }) `
        + @("problems:") + @($problems | ForEach-Object { "- $_" })
    Write-Utf8File -Path (Join-Path $OutputPath "results.txt") -Lines $report
    $report | ForEach-Object { Write-Host $_ }

    if (-not [string]::IsNullOrWhiteSpace($env:GITHUB_STEP_SUMMARY)) {
        $table = @(
            "### Framework Java $Platform",
            "",
            "| Group | Tests | Skipped | First test start to last end |",
            "| --- | ---: | ---: | ---: |"
        ) + @($groups | ForEach-Object {
            "| $($_.group) | $($_.tests) | $($_.skipped) | $([Math]::Round($_.seconds / 60, 1)) min |"
        }) + @("| total | $testCount | $skippedCount | |", "", "Failures: $failureCount") `
            + @($problems | ForEach-Object { "- $_" }) `
            + @(if ($skippedTests.Count -gt 0) {
                "", "<details><summary>Skipped on $Platform, so not tested there: $($skippedTests.Count)</summary>", ""
                $skippedTests | ForEach-Object { "- ``$_``" }
                "", "</details>"
            }) + @("")
        [IO.File]::AppendAllLines($env:GITHUB_STEP_SUMMARY, [string[]]$table)
    }
    if ($problems.Count -gt 0) {
        throw ($problems -join [Environment]::NewLine)
    }
}

function Merge-Groups {
    $prefix = "framework-java-results-$Platform-"
    $suites = @(Get-ChildItem -LiteralPath $InputPath -Directory -Filter "$prefix*" | ForEach-Object {
        Read-Suites (Join-Path $_.FullName "framework/languages/java") $_.Name.Substring($prefix.Length)
    })
    Write-Summary $suites
}

function Compare-Summaries {
    # -Force: the downloaded artifacts keep their ".artifacts/..." path, and
    # Linux pwsh treats a dot-directory as hidden and skips it otherwise.
    $summaryFiles = @(Get-ChildItem -LiteralPath $InputPath -Filter "summary.json" -File -Recurse -Force -ErrorAction SilentlyContinue)
    $summaries = @{}
    foreach ($summaryFile in $summaryFiles) {
        $summary = Get-Content -LiteralPath $summaryFile.FullName -Raw | ConvertFrom-Json
        if ([string]::IsNullOrWhiteSpace([string]$summary.platform)) {
            throw "Test summary does not identify its platform: $($summaryFile.FullName)"
        }
        $summaries[[string]$summary.platform] = $summary
    }

    if ($Platforms.Count -lt 2) {
        throw "-Platforms must name at least two platforms in compare mode"
    }
    foreach ($required in $Platforms) {
        if (-not $summaries.ContainsKey($required)) {
            Write-Utf8File -Path $OutputPath -Lines @(
                "comparison=unavailable",
                "missing_platform=$required",
                "windows_only_failures:"
            )
            throw "Missing Framework Java test summary for $required"
        }
    }

    $labels = @{ "linux-x64" = "linux"; "win-x64" = "windows"; "linux-arm64" = "linux_arm64"; "macos-arm64" = "macos_arm64" }
    $baseline = $summaries[$Platforms[0]]
    $baselineFailed = @($baseline.failedTests | ForEach-Object { [string]$_ })
    $failureCounts = @($Platforms | ForEach-Object { "$($labels[$_])_failures=$($summaries[$_].failures)" })
    $countsMatch = @($Platforms | Where-Object { [int]$summaries[$_].failures -ne [int]$baseline.failures }).Count -eq 0

    $report = @("comparison=$(if ($countsMatch) { 'match' } else { 'mismatch' })") `
        + @($Platforms | ForEach-Object { "$($labels[$_])_tests=$($summaries[$_].tests)" }) `
        + $failureCounts `
        + @(foreach ($name in $Platforms | Select-Object -Skip 1) {
            "$($labels[$name])_only_failures:"
            $summaries[$name].failedTests | Where-Object { $baselineFailed -notcontains $_ } |
                Sort-Object -Unique | ForEach-Object { "- $_" }
        })
    Write-Utf8File -Path $OutputPath -Lines $report

    $report | ForEach-Object { Write-Host $_ }
    if (-not $countsMatch) {
        throw "Failure counts differ between platforms: $($failureCounts -join ', ')"
    }
}

switch ($Mode) {
    "summarize" { Write-Summary @(Read-Suites $InputPath $Group) }
    "merge" { Merge-Groups }
    "compare" { Compare-Summaries }
}
