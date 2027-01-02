$e2eClasspath = 'e2e/build/install/e2e/lib/*'
$javaFlags = @('--enable-native-access=ALL-UNNAMED', '-Dstdout.encoding=UTF-8', '-Dstderr.encoding=UTF-8')

function Initialize-Console {
    if ($PSVersionTable.PSVersion.Major -lt 7) { throw 'PowerShell 7 or later is required.' }
    [Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
}

function Build-Local {
    [string[]]$tasks = if ($args.Count) { $args } else { 'installDist' }
    New-Item -ItemType Directory -Force '.logs' | Out-Null
    $gradlew = if ($IsWindows) { './gradlew.bat' } else { './gradlew' }
    & $gradlew --no-daemon --max-workers=4 @tasks :e2e:javaHome *> '.logs/build.log'
    if ($LASTEXITCODE -ne 0) {
        Get-Content '.logs/build.log' -Tail 35 | Write-Host
        throw 'Local build failed.'
    }
}

function Get-LocalJava {
    if ((Test-Path '.logs/java-home.txt' -PathType Leaf) -and
        (Test-Path 'e2e/build/install/e2e/lib' -PathType Container)) {
        $homePath = (Get-Content '.logs/java-home.txt' -Raw).Trim()
        $binary = if ($IsWindows) { 'bin/java.exe' } else { 'bin/java' }
        $java = Join-Path $homePath $binary
        if (Test-Path -LiteralPath $java -PathType Leaf) { return $java }
    }
}

function Test-RunningServer {
    if (-not (Test-Path '.logs/server.json' -PathType Leaf)) { return $false }
    $java = Get-LocalJava
    if (-not $java) { return $false }
    & $java -cp "$e2eClasspath" MyGame.e2e.ServerHost --is-running | Out-Null
    return ($LASTEXITCODE -eq 0)
}

function Assert-NoRunningServer {
    if (Test-RunningServer) {
        throw "A server is already running. Stop it with Ctrl+C in its terminal before building."
    }
}
