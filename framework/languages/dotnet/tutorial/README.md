# .NET Tutorial

This tutorial runs `Server` and `Client` in separate processes on the same mesh. They need etcd to share Spot and Actor locations. An in-memory store suffices when one process hosts all roles. Follow the [quickstart](../quickstart/README.md) to send your first request without external services.

A program that the feature-by-feature guide reads code out of. Follow the
chapters one at a time and this program grows in that same order.

This tutorial runs from `tutorial/` in the `zlink-dotnet-examples` repository. The
Korean canonical version, including the full chapter-by-chapter walkthrough,
the code-snippet marker table the docs generator reads, and the list of
places this code corrects the guide text, is [README.ko.md](README.ko.md).

## Prerequisites

Bash blocks run on Linux, macOS, and WSL; PowerShell blocks run on Windows PowerShell 7. `cmd` is not supported.

- **.NET SDK 8.0 or later** -- `dotnet --version` must report an `8.0.x` (or
  newer) SDK.
- **Docker Desktop** (or another Docker Engine) -- rooms, queues, and players
  need a Location Store to record where they live. Channel messaging alone
  does not need one.

**Linux · macOS · WSL — bash**

```bash title="linux"
printf '{"data":"/data/store","namespace":"zlink-tutorial","listen":"0.0.0.0:2379","allowPlaintext":true}\n' > location.json
container=$(docker create --name zlink-tutorial-dotnet-location -p 127.0.0.1:2379:2379 ghcr.io/zlinksystems/zlink-location:0.37.0)
docker cp location.json "$container:/etc/zlink-location/location.json"
docker start "$container"
rm -f location.json
```

**Windows — PowerShell 7**

```powershell title="windows"
'{"data":"/data/store","namespace":"zlink-tutorial","listen":"0.0.0.0:2379","allowPlaintext":true}' | Set-Content -NoNewline -Encoding utf8 location.json
$container = docker create --name zlink-tutorial-dotnet-location -p 127.0.0.1:2379:2379 ghcr.io/zlinksystems/zlink-location:0.37.0
docker cp location.json "${container}:/etc/zlink-location/location.json"
docker start $container
Remove-Item location.json
```

## Download and install

The tutorial references only the published `Zlink.Framework` NuGet package. Clone the
`zlink-dotnet-examples` repository and run this file's commands from its `tutorial/`
directory (a repository checkout runs the same commands from
`framework/languages/dotnet/tutorial`). The first build's implicit `dotnet restore` fetches
that package from nuget.org.

## Build

This keeps the code the docs show and the library a reader gets from
nuget.org the same thing. Building inside the repository still references
the `Zlink.Framework` package, and copying just this directory out still
builds the same way.

**Linux · macOS · WSL — bash**

```bash title="linux"
dotnet build Tutorial.sln -c Release
```

**Windows — PowerShell 7**

```powershell title="windows"
dotnet build Tutorial.sln -c Release
```

Switch to this only when you need to diff against the repository source
(only works inside a repository checkout):

```bash
dotnet build Tutorial.sln -c Release -p:ZLinkTutorialUseLocalSource=true
```

The package version lives in
[`Directory.Packages.props`](Directory.Packages.props), and
`scripts/local-package/sync-version.py` keeps it in sync with `../VERSION`.

## Run

Start the Server in the background first, then the Client, which opens HTTP
on top of it. Once both are ready, one request confirms they are connected,
and this leaves that result in a file the next section reads.

**Linux · macOS · WSL — bash**

```bash title="linux"
dotnet run --project Server/Server.csproj -c Release --no-build > server.log 2>&1 &
echo $! > server.pid
dotnet run --project Client/Client.csproj -c Release --no-build > client.log 2>&1 &
echo $! > client.pid
for _ in $(seq 1 60); do
  curl -sf http://127.0.0.1:5080/players/warmup/profile >/dev/null 2>&1 && break
  sleep 1
done
```

**Windows — PowerShell 7**

```powershell title="windows"
$server = Start-Process dotnet -ArgumentList "run","--project","Server/Server.csproj","-c","Release","--no-build" `
  -RedirectStandardOutput server.log -RedirectStandardError server.err.log -PassThru -WindowStyle Hidden
$server.Id | Out-File server.pid
$client = Start-Process dotnet -ArgumentList "run","--project","Client/Client.csproj","-c","Release","--no-build" `
  -RedirectStandardOutput client.log -RedirectStandardError client.err.log -PassThru -WindowStyle Hidden
$client.Id | Out-File client.pid
for ($i = 0; $i -lt 60; $i++) {
  try { Invoke-RestMethod -Uri "http://127.0.0.1:5080/players/warmup/profile" -TimeoutSec 2 | Out-Null; break }
  catch { Start-Sleep -Seconds 1 }
}
```

## Verify

Examples smoke runs this block exactly as written.

A `/players/p1/profile` response containing `"playerId":"p1"` means the Server and
Client found each other (the same request "Run" issued). Once confirmed, stop both
processes.

**Linux · macOS · WSL — bash**

```bash title="linux"
curl -sf http://127.0.0.1:5080/players/p1/profile | grep -q '"playerId":"p1"'
echo "tutorial-http=ok"
```

**Windows — PowerShell 7**

```powershell title="windows"
$profile = Invoke-RestMethod -Uri 'http://127.0.0.1:5080/players/p1/profile'
if ($profile.playerId -ne 'p1') { throw "tutorial verify failed: $($profile | ConvertTo-Json -Compress)" }
Write-Output 'tutorial-http=ok'
```

Each feature's own `curl` command under the Korean canonical's chapter
walkthrough must return the response written next to it for that feature to
count as working. To check the whole tutorial the way CI does, follow
[`.github/workflows/framework-tutorial.yml`](https://github.com/zlinksystems/zlink/blob/main/.github/workflows/framework-tutorial.yml)
in order -- its last line after every step passes is `all tutorial steps
passed`.

## Stop

Stop the processes started by the Run section.

**Linux · macOS · WSL — bash**

```bash title="linux"
for pid in "$(cat client.pid)" "$(cat server.pid)"; do
  pkill -TERM -P "$pid" 2>/dev/null || true
  kill "$pid" 2>/dev/null || true
done
docker rm -f zlink-tutorial-dotnet-location 2>/dev/null || true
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
# Same as `|| true` in the Linux block: a failed removal does not fail shutdown.
docker rm -f zlink-tutorial-dotnet-location *>$null || $null
```

## Opening it in an IDE

Open `Tutorial.sln` in Rider or Visual Studio 2022 or 2026. Use a `Multiple startup projects`
configuration with `Server` first and `Client` second, or run the projects individually in that
order. Stop with the IDE's Stop button.

## Troubleshooting

- **Docker is not running / cannot connect to the Location server** -- start
  Docker and start the Location server again with the command under Prerequisites.
- **Port 2379 is already in use** -- stop the previous
  `zlink-tutorial-dotnet-location` container and start it again.
- **`dotnet` reports no compatible SDK** -- install the .NET 8.0 (or newer)
  SDK.
- **Fixed RID reclaim waits before publication.** The wait starts when the
  old owner lease is observed invalid, or when the descriptor is already
  missing. This includes a restart after normal shutdown removed the
  descriptor. The default fencing margin is five seconds, so publication
  waits three times that margin (15 seconds) from the first observation. The
  host remains `Preparing` during this wait and retries at the owner lease
  renewal interval. After a forced stop, the previous owner lease can remain
  valid for up to 30 seconds (the default TTL)
  ([default owner lease settings](https://github.com/zlinksystems/zlink/blob/main/framework/doc/framework/common/spec/server/05-location-relocation/01-location-runtime.ko.md#L706-L714)),
  making the earliest recreation about 45 seconds after the last successful
  renewal started. To start fresh, remove and recreate the tutorial Location server container.

## HttpClient

`HttpClient` is an external HTTP client program that calls the tutorial Client
and Server surfaces through `ZLinkHttpClient`. It references only the
`Zlink.HttpClient` package, so the calls are usable as source snippets in the
feature guides without referencing Framework internals.

With Server and Client running, build and run it as follows:

**Linux · macOS · WSL — bash**

```bash title="linux"
dotnet build Tutorial.sln -c Release
dotnet run --project HttpClient/HttpClient.csproj -c Release --no-build
```

**Windows — PowerShell 7**

```powershell title="windows"
dotnet build Tutorial.sln -c Release
dotnet run --project HttpClient/HttpClient.csproj -c Release --no-build
```

The recorded output is:

```
first request: p1 rookie
request shaping: status 200 weight 2
json body: player 200 room 4400f753-2bf4-45dc-aa7e-84714c27822e chat 202
response kinds: typed 200 raw application/json; charset=utf-8 fetch speedy-p2
compressed response: 200 encoding-removed True
redirect: 200 p1
basic auth: without 401 with 200
download stream: chunks 2 bytes 74
upload stream: imported 3
error kinds: bad request InternalFailure connection refused Unavailable
```

The operational routes can be checked with these requests. The admin route
requires Basic auth; without it the response is 401 with
`WWW-Authenticate: Basic realm="tutorial-admin"`.

```bash
curl -i -u ops:tutorial-admin -X POST \
  "http://127.0.0.1:5081/admin/channels/profile/weight?value=2"
# 200 {"channel":"profile","weight":2}

curl -i http://127.0.0.1:5081/fanout/broadcast/ready
# 200 when the broadcast subscriber is ready; otherwise 503

curl -i http://127.0.0.1:5080/player/p1
# 301 Location: /players/p1

curl -i -H 'Accept-Encoding: gzip' http://127.0.0.1:5080/rooms/$ROOM
# 200 Content-Encoding: gzip

curl -i http://127.0.0.1:5080/rooms/$ROOM/export
# 200 Content-Type: application/x-ndjson
# {"roomId":"..."}
# {"message":"p1: hello"}

curl -X POST http://127.0.0.1:5080/rooms/$ROOM/import \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary $'{"playerId":"p2","text":"one"}\n{"playerId":"p2","text":"two"}\n{"playerId":"p2","text":"three"}\n'
# {"imported":3}
```

The source marker table for the HTTP client is:

| Marker | Source |
|---|---|
| `http-client-create` | `HttpClient/Program.cs` |
| `http-first-request` | `HttpClient/Program.cs` |
| `http-request-shaping` | `HttpClient/Program.cs` |
| `http-json-body` | `HttpClient/Program.cs` |
| `http-response-kinds` | `HttpClient/Program.cs` |
| `http-compressed-response` | `HttpClient/Program.cs` |
| `http-redirect` | `HttpClient/Program.cs` |
| `http-basic-auth` | `HttpClient/Program.cs` |
| `http-download-stream` | `HttpClient/Program.cs` |
| `http-upload-stream` | `HttpClient/Program.cs` |
| `http-error-kinds` | `HttpClient/Program.cs` |
