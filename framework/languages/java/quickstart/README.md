[English](./README.md) | [한국어](./README.ko.md)

This is the smallest project: two processes call each other once over a channel, with no
location store because each client names the server endpoint directly.

<!-- zlink-lang: java -->
# ZLink Java quickstart

This is `quickstart/` in `zlink-java-examples`, containing only Java subprojects.
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
# ZLink Kotlin quickstart

This is `quickstart/` in `zlink-kotlin-examples`, containing only Kotlin subprojects.
<!-- zlink-lang: end -->

| | Purpose |
|---|---|
| **quickstart** (here) | Installs packages and reaches the first reply |
| tutorial (`tutorial/`) | Adds features one at a time. The feature guides read this code |
| samples (`samples/`) | Shows applications with a complete business flow |

## Prerequisites

Bash blocks run on Linux, macOS, and WSL; PowerShell blocks run on Windows PowerShell 7. `cmd` is not supported.

- JDK 25 or newer. This project's toolchain is pinned to 25.
- The Gradle wrapper included in this directory. It downloads Gradle and the packages from
  Maven Central on the first build.
- No Location server or other external service.

## Download and install

<!-- zlink-lang: java -->
Clone [`zlink-java-examples`](https://github.com/zlinksystems/zlink-java-examples).
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
Clone [`zlink-kotlin-examples`](https://github.com/zlinksystems/zlink-kotlin-examples).
<!-- zlink-lang: end -->
Run the commands below from its `quickstart/` directory.

`gradle/libs.versions.toml` pins the framework, Spring Boot, Kotlin, and Jackson versions.
The `systems.zlink:zlink` binding is not listed; it resolves transitively from
`zlink-framework-core`.

<!-- zlink-lang: kotlin -->
The Kotlin Client also declares `kotlinx-coroutines-reactor` without a version in its
subproject build file. Its version is resolved by the transitive coroutine constraints.
<!-- zlink-lang: end -->

## Build

**Linux · macOS · WSL — bash**

<!-- zlink-lang: java -->
```bash title="linux"
./gradlew :java:Server:installDist :java:Client:installDist
```
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
```bash title="linux"
./gradlew :kotlin:Server:installDist :kotlin:Client:installDist
```
<!-- zlink-lang: end -->

**Windows — PowerShell 7**

<!-- zlink-lang: java -->
```powershell title="windows"
.\gradlew.bat :java:Server:installDist :java:Client:installDist
```
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
```powershell title="windows"
.\gradlew.bat :kotlin:Server:installDist :kotlin:Client:installDist
```
<!-- zlink-lang: end -->

## Run

Run one language pair at a time. Each Server listens on `tcp://127.0.0.1:7101` and handles the
`greeting` channel. Each Client listens on `tcp://127.0.0.1:7102`, connects to
`tcp://127.0.0.1:7101`, and serves `GET /hello/{name}` on `http://127.0.0.1:5080`.

**Linux · macOS · WSL — bash**

<!-- zlink-lang: java -->
```bash title="linux"
./java/Server/build/install/Server/bin/Server > server.log 2>&1 &
echo $! > server.pid
./java/Client/build/install/Client/bin/Client > client.log 2>&1 &
echo $! > client.pid
for i in $(seq 1 60); do curl -sf http://127.0.0.1:5080/hello/world > /dev/null && break; sleep 1; done
```
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
```bash title="linux"
./kotlin/Server/build/install/Server/bin/Server > server.log 2>&1 &
echo $! > server.pid
./kotlin/Client/build/install/Client/bin/Client > client.log 2>&1 &
echo $! > client.pid
for i in $(seq 1 60); do curl -sf http://127.0.0.1:5080/hello/world > /dev/null && break; sleep 1; done
```
<!-- zlink-lang: end -->

**Windows — PowerShell 7**

<!-- zlink-lang: java -->
```powershell title="windows"
$server = Start-Process -NoNewWindow .\java\Server\build\install\Server\bin\Server.bat -RedirectStandardOutput server.log -RedirectStandardError server.err.log -PassThru
$server.Id | Set-Content server.pid
$client = Start-Process -NoNewWindow .\java\Client\build\install\Client\bin\Client.bat -RedirectStandardOutput client.log -RedirectStandardError client.err.log -PassThru
$client.Id | Set-Content client.pid
foreach ($i in 1..60) { $answer = curl.exe -s http://127.0.0.1:5080/hello/world; if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 1 }
if ($LASTEXITCODE -ne 0) { throw 'quickstart did not come up' }
```
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
```powershell title="windows"
$server = Start-Process -NoNewWindow .\kotlin\Server\build\install\Server\bin\Server.bat -RedirectStandardOutput server.log -RedirectStandardError server.err.log -PassThru
$server.Id | Set-Content server.pid
$client = Start-Process -NoNewWindow .\kotlin\Client\build\install\Client\bin\Client.bat -RedirectStandardOutput client.log -RedirectStandardError client.err.log -PassThru
$client.Id | Set-Content client.pid
foreach ($i in 1..60) { $answer = curl.exe -s http://127.0.0.1:5080/hello/world; if ($LASTEXITCODE -eq 0) { break }; Start-Sleep -Seconds 1 }
if ($LASTEXITCODE -ne 0) { throw 'quickstart did not come up' }
```
<!-- zlink-lang: end -->

## Verify

Examples smoke runs this block exactly as written.

**Linux · macOS · WSL — bash**

```bash title="linux"
set -e
curl -sf http://127.0.0.1:5080/hello/world | grep -q 'hello, world'
echo "quickstart=ok"
```

**Windows — PowerShell 7**

```powershell title="windows"
$answer = curl.exe -sf http://127.0.0.1:5080/hello/world
if ($LASTEXITCODE -ne 0 -or $answer -notmatch 'hello, world') { throw 'quickstart failed' }
Write-Output 'quickstart=ok'
```

The endpoint returns `hello, world` with HTTP status 200.

## Stop

Stop the processes started by the Run section.

**Linux · macOS · WSL — bash**

```bash title="linux"
for pid in "$(cat client.pid)" "$(cat server.pid)"; do
  pkill -TERM -P "$pid" 2>/dev/null || true
  kill "$pid" 2>/dev/null || true
done
```

**Windows — PowerShell 7**

```powershell title="windows"
foreach ($file in 'client.pid', 'server.pid') {
  if (-not (Test-Path $file)) { continue }
  $processId = Get-Content $file
  if ($processId -match '^[0-9]+$' -and (Get-Process -Id $processId -ErrorAction SilentlyContinue)) {
    taskkill /PID $processId /T /F | Out-Null
    if ($LASTEXITCODE -ne 0) { continue }
  }
  Remove-Item $file
}
```

## Running from an IDE

Open `quickstart/` as a Gradle project in IntelliJ. In the Gradle tool window, run Java's
`:java:Server:installDist` and `:java:Client:installDist`, or Kotlin's
`:kotlin:Server:installDist` and `:kotlin:Client:installDist`. Use Application configurations to
run Server first and Client second. The Java main classes are
`systems.zlink.quickstart.server.ServerApplication` and
`systems.zlink.quickstart.client.ClientApplication`; Kotlin uses
`systems.zlink.quickstart.server.ServerApplicationKt` and
`systems.zlink.quickstart.client.ClientApplicationKt`. Stop with the IDE's Stop button.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| Ports 7101, 7102, or 5080 are busy | Stop the earlier language pair |
| The curl request cannot connect | Start Server, then Client, and inspect process output |
| The request has no target | Match `connect` and `listen` endpoints |
| The Server exits after startup | Keep `setKeepAlive(true)` in each non-web Server |
<!-- zlink-lang: java -->
| A Client returns a path-variable error | Keep `-parameters` in its compiler options |
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
| A Client coroutine request fails | Keep `kotlinx-coroutines-reactor` in Client |
| Startup or decode fails | Keep the Kotlin Spring plugin and `jackson-module-kotlin` |
<!-- zlink-lang: end -->

## Project layout

| Path | Contents |
|---|---|
<!-- zlink-lang: java -->
| `java/Shared` | Java record contracts |
| `java/Server` | Register the `greeting` handler and listen on port 7101 |
| `java/Client` | Connect and expose `GET /hello/{name}` on port 5080 |
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
| `kotlin/Shared` | Kotlin data-class contracts |
| `kotlin/Server` | Register the `greeting` handler and listen on port 7101 |
| `kotlin/Client` | Connect and expose `GET /hello/{name}` on port 5080 |
<!-- zlink-lang: end -->
| `gradle/libs.versions.toml` | Central package and plugin pins |
| `gradlew`, `gradlew.bat` | Gradle wrapper launchers for Linux and Windows |

## What to carry into your own project

- `gradle/libs.versions.toml`, including the explicit framework, Spring Boot, Kotlin, and
  Jackson versions. Leave `systems.zlink:zlink` to the framework's transitive dependency.
<!-- zlink-lang: java -->
- The Java record contract shapes in `Shared`.
<!-- zlink-lang: end -->
<!-- zlink-lang: kotlin -->
- The Kotlin data-class contract shapes in `Shared`.
<!-- zlink-lang: end -->
- The Server `ZLinkFrameworkConfigurer` block: mesh name, `listen(...)`,
  `channelName(...).server().addRequestHandler(...)`, and `setKeepAlive(true)` for a
  non-web process.
- The Client block: `channelName(...).client()`, `peerConnections().connect(...)`, and the
  `ZLinkRouteClient` call site.
- A production service normally replaces the manual peer connection with a Location Store
  that uses the Location server. This quickstart omits that service dependency.

## Adding rooms and players

The quickstart connects directly to an endpoint and needs no Location Store.

When connections, rooms and APIs run in one process, register the in-memory Location Store (`ZLinkInMemoryLocationStore`) from the base package. Its records disappear on shutdown. Two processes with separate memory stores run independent games.

To share one game, split the roles across processes and configure each to use the same etcd cluster and namespace. Each process can then locate rooms and players by ID.

When combining a game that calls APIs over a RouteMesh channel into one process, register the API handlers in that process and replace the client registration for the remote API with a server registration on the same channel.
