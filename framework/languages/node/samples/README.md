# ZLink Node.js Framework Samples

Seven samples that use the public API of the Node.js/NestJS framework. Clone the
`zlink-node-examples` repository and build and run them from its `samples/` directory.

## Sample list

| Sample | What it shows | Client runtime | Wiring |
|---|---|---|---|
| `Bingo.Ts` | Session, Entry Spot, room Spot, player Actor, timers and bound-session push | Chromium | Location Store |
| `TicTacToe.Ts` | Scale-out across two API and two Play processes, room lookup and live play | Chromium | Manual MeshNode peer and a Location Store for room lookup |
| `SupportChat.Ts` | Conversation ownership, agent assignment, reconnect, idle timers and close notices | Chromium | Location Store |
| `DeliveryDispatch.Ts` | Delivery dispatch, timeout reassignment and customer/courier status notices | Chromium | Location Store |
| `GameQuest.Ts` | Per-player quest-owner Spot, event stream and a read model | Chromium | Location Store |
| `ShoppingMall.Ts` | Order workflow, event stream, an HTTP read model and fanout events | Node.js HTTP client | Location Store |
| `ZoneWorld` | Actor zone crossing, Logical Multicast, node-direct calls, runtime events and an ops UI | Headless Node.js scenario with its own Chromium client | Location Store |

Only TicTacToe wires a MeshNode peer endpoint by hand. The other samples use the Location Store
to find Spot and Actor placement and to wire up peers.

Language-neutral content — business flow, message contracts and the smoke sequence — is owned by
the repository's [common sample document](../../../doc/framework/common/sample/README.en.md) (only
reachable from inside the repository; not needed to run the samples).

## Prerequisites

Bash blocks run on Linux and WSL; PowerShell blocks run on Windows PowerShell 7. `cmd` is not supported.
The sample scripts have not been verified on macOS.

- **Node.js 22 or newer.** `@zlink-systems/zlink` declares `"engines": { "node": ">=22" }`.
  Check with `node --version`. Starting at `@zlink-systems/framework` 0.18.1, it pins
  `zlink@1.2.1`, which carries the Windows prebuild (#656) — an earlier framework release
  still gets `1.2.0` (see "Troubleshooting" below).
- **Docker Desktop (or Docker Engine) running.** Nothing else. Each sample runner creates its own
  Location server container (image and version in `../location-server-image.txt`) and removes it
  when it exits; samples that keep their own data in Redis (`Bingo.Ts` and `ZoneWorld`) also start
  one Redis container (`redis:7.2-alpine`). You never install or start either server yourself.
- **Standalone samples that need Chromium install Playwright inside their own directory.** All six samples
  except `ShoppingMall.Ts` (including `ZoneWorld`) run their client in a real Chromium — see the
  "Client runtime" column above. After `npm install`, run `npm run browser:install` once in that
  sample's directory. In the repository, use the workspace command below instead. `ShoppingMall.Ts`
  uses a plain Node.js HTTP client, so it never needs this.

## Download and install

Clone the `zlink-node-examples` repository and run these commands from its `samples/` directory.
That directory contains `Bingo.Ts/`, `TicTacToe.Ts/`, … the seven samples. Each sample resolves
`@zlink-systems/*` from the npm registry at the version that sample pins. Samples are not an npm
workspace, so install each one separately.

**Linux · WSL — bash**

```bash title="linux"
(cd Bingo.Ts && npm install)
(cd DeliveryDispatch.Ts && npm install)
(cd GameQuest.Ts && npm install)
(cd ShoppingMall.Ts && npm install)
(cd SupportChat.Ts && npm install)
(cd TicTacToe.Ts && npm install)
(cd ZoneWorld && npm install)
(cd Bingo.Ts && npm run browser:install)   # shared by the samples that use Chromium (all but ShoppingMall.Ts)
```

**Windows — PowerShell 7**

```powershell title="windows"
Push-Location Bingo.Ts; npm install; Pop-Location
Push-Location DeliveryDispatch.Ts; npm install; Pop-Location
Push-Location GameQuest.Ts; npm install; Pop-Location
Push-Location ShoppingMall.Ts; npm install; Pop-Location
Push-Location SupportChat.Ts; npm install; Pop-Location
Push-Location TicTacToe.Ts; npm install; Pop-Location
Push-Location ZoneWorld; npm install; Pop-Location
Push-Location Bingo.Ts; npm run browser:install; Pop-Location   # shared by the samples that use Chromium (all but ShoppingMall.Ts)
```

Installing only the samples you plan to check is fine.

Inside the repository, sharing the Node framework workspace, you can prepare everything at once
from the workspace root instead. Build the local binding and HTTP client packages before `npm ci`:
the workspace depends on a tarball under `.artifacts/node-install/npm/`. Then build the framework
so the samples can link its `dist` output. Do not run `npm install` in individual sample directories.

**Linux · WSL — bash (from the repository root)**

```bash title="linux"
scripts/local-package/build-wsl.sh node
scripts/local-package/http-client/build-wsl.sh node
cd framework/languages/node
npm ci
npm run build
npm run browser:install
```

**Windows — PowerShell 7 (from the repository root)**

```powershell title="windows"
$prefix = & .\scripts\local-package\core\fetch-release.ps1
.\scripts\local-package\node\build-windows.ps1 -CorePrefix $prefix
.\framework\languages\node\build-windows.ps1 -SkipSamples
Set-Location framework/languages/node
npm ci
npm run browser:install
```

The Windows framework build creates the local HTTP client tarball and framework `dist` output.

## Build

There is no separate sample build step after installation. Each sample's `npm run sample` (which `run_sample.*` calls)
runs `npm run build` automatically before it runs. To pre-build several samples at once on
Windows, use `build_samples.ps1`.

**Windows — PowerShell 7**

```powershell title="windows"
./build_samples.ps1 Bingo.Ts TicTacToe.Ts
# Omit the arguments to build all seven.
```

Linux/WSL has no separate build step — `run_sample.sh` in "Run" below builds it before running.

## Run

Each sample has a `run_sample.sh` (Linux/WSL) and `run_sample.ps1` (Windows); one invocation runs
one sample. Call it from this directory as-is. The block below runs the seven in turn.

**Linux · WSL — bash**

```bash title="linux"
./Bingo.Ts/run_sample.sh
./DeliveryDispatch.Ts/run_sample.sh
./GameQuest.Ts/run_sample.sh
./ShoppingMall.Ts/run_sample.sh
./SupportChat.Ts/run_sample.sh
./TicTacToe.Ts/run_sample.sh
./ZoneWorld/run_sample.sh
```

**Windows — PowerShell 7**

```powershell title="windows"
./Bingo.Ts/run_sample.ps1
./DeliveryDispatch.Ts/run_sample.ps1
./GameQuest.Ts/run_sample.ps1
./ShoppingMall.Ts/run_sample.ps1
./SupportChat.Ts/run_sample.ps1
./TicTacToe.Ts/run_sample.ps1
./ZoneWorld/run_sample.ps1
```

The detailed criteria for how a run works are owned by the repository's
[common sample document](../../../doc/framework/common/sample/README.en.md), in the section on
sample run scripts and Redis isolation.

The runner generates each role's config file, starts the servers, starts its own Location server
container (and a Redis container for `Bingo.Ts` and `ZoneWorld`), waits for readiness, runs the
client self-check, and cleans up — you never start them yourself.
For example, Bingo's full client flow can be seen in
[`Bingo.Ts/Client/bingo-client-scenario.ts`](Bingo.Ts/Client/bingo-client-scenario.ts).

## Verify

Examples smoke runs this block exactly as written.

Every runner prints `PASS <Sample>` as the last line of standard output and exits `0` on success.

```
PASS TicTacToe.Ts
```

On failure there is no `PASS` line; the runner writes the failing role and the check that failed
to standard error and exits non-zero. Either way, it cleans up the servers, Chromium and containers
it started.

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `docker: Cannot connect to the Docker daemon` | Docker Desktop (or `dockerd`) is not running. Start it and try again |
| `Package mode requires @zlink-systems/... Run npm install in ...` | You skipped `npm install` in that sample's directory. Do "Download and install" above first |
| `npm error gyp ERR! ... ZLINK_CORE_INSTALL_PREFIX must name an absolute installed Core ... package prefix` (Windows) | An earlier framework release pins `@zlink-systems/framework` older than 0.18.1, so it still gets `zlink@1.2.0` — the win32-x64 prebuild (#656) ships from framework 0.18.1 (`zlink@1.2.1`) on. Get that version, or run it under WSL |
| Same error (macOS) | `@zlink-systems/zlink@1.2.1` also has no `darwin-*` prebuild yet. Run it on Linux (x64) or Windows (0.18.1 on) |
| `browserType.launch: Executable doesn't exist` in a Chromium sample | You skipped `npm run browser:install` in that sample's directory |
| Port conflict (`EADDRINUSE`) | The runner picks a random loopback port each time, so this is rare unless you run the same sample twice at once. Retrying usually clears it |
| Playwright reports `Host system is missing dependencies` on Linux | Playwright needs system libraries that aren't installed. Run `npx playwright install-deps chromium` (needs admin rights) |
| `EBADENGINE` (Node version warning) | Node.js is older than 22. Upgrade per "Prerequisites" above |

## Where the documentation lives

Business flow, message contracts and the smoke sequence are owned by the repository's common
sample document. When a Node sample has no setup or run procedure that differs from the common
one, its own directory does not repeat a README.

## MeshNode and channels

One physical mesh is one MeshNode per process. A ChannelName is the logical service group that
MeshNode participates in, and it never creates a separate ROUTER endpoint. Node-direct calls,
ChannelName select-one, Spot, Actor and Logical Multicast all use the same MeshNode. Classic
fanout, which delivers to every subscriber, is a separate PUB/SUB channel.

## The browser client boundary

A client that uses the Stream Connector is built as a browser ESM bundle and runs in a real
Chromium. Node.js is responsible for producing the bundle, serving static files and driving
headless Chromium — it is never used as the Stream Connector's client runtime.

`ZoneWorld/Browser/` is this language's browser UI — inside the repository it is the same content
as the shared TypeScript source (`framework/languages/shared_sample/zoneworld/client/`) that every
language's server connects to, and this one directory is self-contained on its own. See the
repository's
[TypeScript Stream Connector guide](../../../doc/framework/node/guide/stream-connector/README.en.md)
for how to use the connector.
