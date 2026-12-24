# ZLink Framework .NET Samples

.NET samples demonstrate the published `Zlink.Framework` packages, at the
version pinned in `Directory.Packages.props`, through separate server-role
processes and executable client scenarios. Their domain flows and
verification rules follow the
[common sample scenarios](https://github.com/zlinksystems/zlink/blob/main/framework/doc/framework/common/sample/README.ko.md).

This file runs from `samples/` in the `zlink-dotnet-examples` repository. The
Korean canonical version is [README.ko.md](README.ko.md).

## Prerequisites

Bash blocks run on Linux and WSL; PowerShell blocks run on Windows PowerShell 7. `cmd` is not supported.
The sample scripts have not been verified on macOS.

- **.NET SDK 8.0** -- `dotnet --version` reports an `8.0.x` SDK, on PATH.
- **Docker Desktop** (or another Docker Engine), running and reachable from
  the shell that starts a sample. Every `run_sample.sh`/`run_sample.ps1`
  starts and removes its own single-use Redis container (`redis:7.2-alpine`,
  ports 22000-22099) for that run -- nothing else needs Redis installed
  separately, and no container is left behind after a run finishes.
- **PowerShell** for the `.ps1` runners: Windows PowerShell 5.1 (built into
  Windows) or PowerShell 7 both work.
- ZoneWorld's `--browser-smoke` flag additionally needs
  Node.js and npm, and only works from a full repository checkout (see
  [ZoneWorld](ZoneWorld)); it is off by default and not required for the
  seven-sample check below.

## Download and install

Each sample references the published `Zlink.Framework`/`Zlink.Stream.Connector`
NuGet packages (`nuget.config` in this directory points only at
`nuget.org`); clone the `zlink-dotnet-examples` repository and run the commands
in this file from its `samples/` directory (a repository checkout runs the same
commands from `framework/languages/dotnet/samples`). `dotnet restore` (run
implicitly by `dotnet build`, below) fetches them the first time you build a sample.

## Build

Each `run_sample.sh`/`run_sample.ps1` builds its own sample before running
it -- there is no separate build step to run first. To build one sample by
hand (for example to check it compiles without running it):

**Linux · WSL — bash**

```bash title="linux"
dotnet build TicTacToe/TicTacToe.sln
```

**Windows — PowerShell 7**

```powershell title="windows"
dotnet build TicTacToe\TicTacToe.sln
```

## Opening it in an IDE

Opening `Samples.sln` in Rider or Visual Studio 2022 or 2026 opens the seven samples' projects,
one solution folder each. To open one sample, open `<Sample>/<Sample>.sln`. Both solutions point
at the same project files, so a build from either gives the same result.

A sample scenario is run by `run_sample.sh`/`run_sample.ps1`, not by the IDE's startup projects.
The runner creates the Redis container for that run, writes each server role's configuration file
and endpoint, starts the same project as several instances, drives the client scenario to the end
and then cleans everything up — none of which `Multiple startup projects` can produce. The IDE is
for reading, editing and building the code; to debug one role, start the runner and attach to that
role's process (Rider **Run → Attach to Process**, Visual Studio **Debug → Attach to Process**;
the process name is the role's project name). The runner stops the processes; the attached
debugger is detached with the IDE's Stop button.

## Run

Each sample root owns `run_sample.sh` and `run_sample.ps1`, and one invocation
runs one sample. The
[common sample document](https://github.com/zlinksystems/zlink/blob/main/framework/doc/framework/common/sample/README.ko.md)
owns this rule in its "The Sample Run Script And Redis Isolation Standard"
section; what follows is only the command for this language, run from this
`samples` directory (`framework/languages/dotnet/samples` in a repository
checkout, or `samples/` in the cloned examples repository). The runner
starts its own Redis container in Docker itself -- do not start one by hand.
This saves the run's own output to a file the next section checks.

**Linux · WSL — bash**

```bash title="linux"
set -o pipefail
./TicTacToe/run_sample.sh 2>&1 | tee tictactoe-run.log
```

**Windows — PowerShell 7**

```powershell title="windows"
.\TicTacToe\run_sample.ps1 *>&1 | Tee-Object -FilePath tictactoe-run.log
if ($LASTEXITCODE -ne 0) { throw "run_sample.ps1 failed with exit $LASTEXITCODE" }
```

There are seven .NET samples, so checking them all takes seven invocations.
Substitute `Bingo`, `DeliveryDispatch`, `GameQuest`, `ShoppingMall`,
`SupportChat`, `TicTacToe`, and `ZoneWorld` (and each one's own completion
marker below) in turn, one at a time.

The runner creates
role-specific configuration files, starts each role as a separate process,
waits for readiness, runs the probe or client self-check, and then removes the
processes and Redis container it created. Server code starts only its own role.

## Verify

Examples smoke runs this block exactly as written.

A successful run builds, runs every scenario, tears every role down cleanly,
and prints that sample's completion marker as its last line before exiting
`0`:

| Sample | Marker |
|---|---|
| TicTacToe | `tictactoe-placement=completed` |
| Bingo | `bingo-placement=completed` |
| SupportChat | `supportchat-placement=completed` |
| ShoppingMall | `shoppingmall-placement=completed` |
| DeliveryDispatch | `deliverydispatch-placement=completed` |
| GameQuest | `gamequest-placement=completed` |
| ZoneWorld | `zoneworld=completed` |

For TicTacToe, that means `tictactoe-run.log` from "Run" above ends with
`tictactoe-placement=completed`:

**Linux · WSL — bash**

```bash title="linux"
grep -q 'tictactoe-placement=completed' tictactoe-run.log
echo "tictactoe=ok"
```

**Windows — PowerShell 7**

```powershell title="windows"
if (-not (Select-String -Path tictactoe-run.log -Pattern 'tictactoe-placement=completed' -Quiet)) {
  throw "tictactoe verify failed"
}
Write-Output 'tictactoe=ok'
```

A nonzero exit code, or any line starting `scenario ... FAILED` /
`!! ... withheld`, means the run did not pass; the runner still cleans up its
processes and Redis container either way.

## Troubleshooting

- **Docker is not running** -- `run_sample.sh`/`run_sample.ps1` fails
  immediately with a message that Docker is required. Start Docker Desktop
  (or your Docker Engine) and retry.
- **`Could not find N free ports` / a role fails to bind its endpoint** --
  something else on the machine is using a port in the sample's ephemeral
  ranges (22000-22099 for the run's Redis container, 22100-23999 for role
  endpoints). Close whatever is using them, or just retry -- the runner picks
  a new random set of ports each time.
- **`dotnet` reports no compatible SDK** -- install the .NET 8.0 SDK; a newer
  major SDK alone is not enough unless it still carries an `8.0.x` runtime.
- A sample container or process left behind after a crashed run -- every
  container a sample runner creates is named `zlink-<sample>-dotnet-redis-*`; remove
  it with `docker rm -f` if a run was interrupted (Ctrl-C, killed shell)
  before its own cleanup ran.

## Samples

| Sample | Purpose | Peer topology |
|---|---|---|
| [TicTacToe](TicTacToe) | Two API roles and two Play roles demonstrate room lookup, Actor turns, and real-time game messages. | Manual MeshNode peers; Redis room route store |
| [Bingo](Bingo) | Session admission, Entry and room Spots, Actor binding, timer draws, and bound-session notifications. | Redis location store |
| [SupportChat](SupportChat) | API, Support, and Session roles demonstrate conversation ownership, reconnect, idle timeout, and close notifications. | Redis location store |
| [ShoppingMall](ShoppingMall) | Commerce API and order workflow roles demonstrate event-sourced orders, projections, and fanout events. | Redis location store |
| [DeliveryDispatch](DeliveryDispatch) | Dispatch, courier, tracking, and customer gateway roles demonstrate timeout reassignment and session push. | Redis location store |
| [GameQuest](GameQuest) | Session and player quest owner roles demonstrate event-sourced quest progress and projections. | Redis location store |
| [ZoneWorld](ZoneWorld) | Gateway, ZoneNode, and Ops roles demonstrate Actor transfer, zone Logical Multicast, Node direct operations, runtime events, and browser visualization. | Redis location store |

TicTacToe is the only sample that configures MeshNode peers manually. Every
other sample uses the Redis location store to resolve Spot and Actor locations
and establish MeshNode peers.

## MeshNode And Channel Names

Each physical mesh has one MeshNode per process. `ChannelName(...)` adds logical
service membership to that MeshNode and does not create another ROUTER endpoint.
Node direct, ChannelName select-one, Spot, Actor, and Logical Multicast operations
share the MeshNode. Classic fanout remains a separate PUB/SUB channel.

```csharp
var mesh = options.AddRouteMesh("game")
    .Listen("tcp://127.0.0.1:7300"); // Creates this process's MeshNode endpoint.

mesh.ChannelName("orders"); // Adds logical service membership without another ROUTER.

options.AddFanoutChannel("events")
    .EnablePublisher("tcp://127.0.0.1:7400"); // Classic fanout uses its own PUB endpoint.
```

## Configuration And Contracts

Framework hosts bind endpoint, Redis, routing ID, timeout, and logging settings
from role-specific configuration files and pass typed settings to
`AddZLinkFramework(...)`. Application code does not read those values directly
from environment variables. A standalone client accepts only the external
endpoint and scenario options it must know through validated command-line
arguments or its own configuration file.

Shared projects contain only message contracts serialized by both client and
server roles. Server topology and framework settings belong under
`Server/Configuration`; client and probe settings belong to their respective
projects.

For a manual TicTacToe run, give each role its own configuration file:

```bash
dotnet run --project TicTacToe/Server.Play -- --config ./appsettings.play-a.json
dotnet run --project TicTacToe/Server.Play -- --config ./appsettings.play-b.json
dotnet run --project TicTacToe/Server.Api -- --config ./appsettings.api-a.json
dotnet run --project TicTacToe/Server.Api -- --config ./appsettings.api-b.json
```
