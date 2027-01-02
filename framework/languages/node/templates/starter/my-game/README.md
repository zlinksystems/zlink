# MyGame Node.js starter

Run `./run-server.sh` to start one process with an in-memory location store. It accepts WebSocket connections and registers a room mesh and a Ping API. The same entry point can run each role on a separate host.

```mermaid
flowchart LR
    Client["STREAM client"] -->|WebSocket| Server["single: players, rooms, API, in-memory store"]

```

## Prerequisites

Install Node.js 22 or later and npm. Use Bash or PowerShell 7. Docker with Compose v2 is optional for container builds and isolated container tests.

`package.json` pins Framework and the STREAM connector to `0.34.0`. npm restores public packages. Do not add repository source references or a private feed.

## Build

To build locally, run `npm ci` and `npm run build`. To build the Docker images instead, run the following commands.

```bash
./run-e2e.sh --build-only
```

The build command removes its image tags after checking the build; Docker retains reusable build layers. PowerShell provides the same command.

```powershell
.\run-e2e.cmd -BuildOnly
```

Both commands compile the TypeScript server and e2e runner.

## Run the server and e2e

Start the server in one terminal and run the connection check in another. Both commands work without Docker when the server is ready.

```bash
./run-server.sh
./run-e2e.sh
```

```powershell
.\run-server.cmd
.\run-e2e.cmd
```

The Windows wrappers start PowerShell 7 with UTF-8 output and a process-scoped execution policy. The equivalent PowerShell scripts are `run-server.ps1` and `run-e2e.ps1`.

`run-server` installs dependencies, builds the project and starts `single`. Use Ctrl+C to stop it. To use another port, set `STREAM_BIND=ws://127.0.0.1:7010` before startup.

`run-e2e` connects to the server recorded in `.logs/server.json`. For a separate process without Docker, run `./run-e2e.sh --local` or `.\run-e2e.cmd -Local`. The isolated run also verifies drain and shutdown.

See `.logs/run-<id>/` for stdout, stderr, message flow and failure details. Container builds write to `.logs/docker-<project>/`.

## Client connection

### Endpoint and connection handshake

The `players` listener defaults to `ws://0.0.0.0:7000`. Connect locally at `ws://127.0.0.1:7000`. When binding port zero, read the assigned port from `READY`.

This starter registers no game packet handler, Actor, Spot, or authentication. `e2e/client.mts` only connects with the public connector and closes it. The connector performs the STREAM protocol handshake; there is no application login/join packet or game response to await. Add typed DTOs, server handlers, and an e2e scenario before sending game messages. A raw WebSocket JSON message is not the STREAM handshake.

### Connector installation

External clients need a reachable address and an exposed port. HTTPS web pages require a secure `wss://` deployment.

Use the same connector release as `package.json` dependencies `@zlink-systems/framework` and `@zlink-systems/stream-connector`. Replace `<version>` in the installation commands with that release. Check linked guides against that pin; engine adapters follow the linked repository READMEs. All clients use this template's packet contract.

| Client                             | Connector installation                                                                                                                                                                                                                                                                                                                                                                                                                                                        | Documentation guide                                                                                                                                                          |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Unity                              | Native/Editor: restore `Zlink.Stream.Connector` with NuGetForUnity. WebGL: add the `com.zlink.stream-connector.webgl` UPM Git package; include only the connector assembly for the active target. See the [Unity README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Unity/README.md) and its package manifest.                                                                                                                               | [.NET engine integration](https://docs.zlink.systems/dotnet/guide/stream-connector/12-engine-integration/)                                                                   |
| Unreal                             | Copy `framework/languages/cpp/connector/engines/unreal` into `Plugins/ZLinkStreamConnector`, then package the native connector under `ThirdParty/ZLink` as described in the [Unreal README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Unreal/README.md).                                                                                                                                                                                    | [C++ engine integration](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/)                                                                       |
| Godot                              | .NET: add the NuGet package `Zlink.Stream.Connector` and run `dotnet restore`; see the [C# README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Godot/csharp/README.md). GDExtension: build the C++ Godot adapter against the framework prebuilt and matching `godot-cpp`; see the [C++ README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Godot/cpp/README.md). The .NET sample does not support Web export. | [.NET](https://docs.zlink.systems/dotnet/guide/stream-connector/12-engine-integration/), [C++](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/) |
| Cocos Creator                      | Web target: `npm install @zlink-systems/stream-connector@<version>`; see the [Cocos Creator README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/CocosCreator/README.md). This package does not provide a Creator native adapter.                                                                                                                                                                                                              | [TypeScript engine integration](https://docs.zlink.systems/node/guide/stream-connector/12-engine-integration/)                                                               |
| Axmol                              | Copy `framework/languages/cpp/connector/engines/axmol` into `third_party/zlink_axmol_connector` and link `zlink::stream_connector` from the installed C++ framework package; see the [Axmol README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Axmol/README.md).                                                                                                                                                                             | [C++ engine integration](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/)                                                                       |
| Web browser (TypeScript connector) | `npm install @zlink-systems/stream-connector@<version>`; import the package root in the browser build. Use `ws://` or `wss://`, subject to the page's security policy.                                                                                                                                                                                                                                                                                                        | [TypeScript connector](https://docs.zlink.systems/node/guide/stream-connector/)                                                                                              |
| C++                                | Install the C++ framework prebuilt containing the connector; use `find_package(zlink_stream_connector_cpp CONFIG REQUIRED)` and link `zlink::stream_connector`.                                                                                                                                                                                                                                                                                                               | [C++ connector](https://docs.zlink.systems/cpp/guide/stream-connector/)                                                                                                      |
| C#/.NET                            | `dotnet add package Zlink.Stream.Connector --version <version>`                                                                                                                                                                                                                                                                                                                                                                                                               | [.NET connector](https://docs.zlink.systems/dotnet/guide/stream-connector/)                                                                                                  |
| Java                               | Add Maven/Gradle dependency `systems.zlink:zlink-stream-connector:<version>`.                                                                                                                                                                                                                                                                                                                                                                                                 | [Java connector](https://docs.zlink.systems/java/guide/stream-connector/)                                                                                                    |
| Kotlin                             | Add `systems.zlink:zlink-stream-connector:<version>` and `systems.zlink:zlink-framework-kotlin:<version>` for the coroutine wrapper.                                                                                                                                                                                                                                                                                                                                          | [Kotlin connector](https://docs.zlink.systems/kotlin/guide/stream-connector/)                                                                                                |
| Node                               | `npm install @zlink-systems/stream-connector@<version>`; use the package root and Node.js 22 or later.                                                                                                                                                                                                                                                                                                                                                                        | [Node connector](https://docs.zlink.systems/node/guide/stream-connector/)                                                                                                    |

### Connection example

Save as `e2e/connect-once.mts` in a copy, run `npm run build`, then `node dist/e2e/connect-once.mjs ws://127.0.0.1:7000` while the server is running.

```typescript
import {
  zlinkStreamConnectorFactory,
  zlinkStreamJsonCodec,
  ZlinkStreamDispatchMode
} from '@zlink-systems/stream-connector';

const endpoint = process.argv[2];
if (!endpoint) throw new Error('Pass the Session endpoint from READY');
const client = zlinkStreamConnectorFactory.create({
  endpoint,
  codec: zlinkStreamJsonCodec,
  dispatchMode: ZlinkStreamDispatchMode.Immediate,
  reconnect: { enabled: false }
});
try {
  await client.connect();
  console.log('STREAM connected; no game packets are registered');
} finally {
  await client.close();
}
```

## Local e2e

Run the default Docker scenario from this directory.

```bash
./run-e2e.sh
./run-e2e.sh --scenario connect
```

The isolated `connect` scenario waits for node READY, connects and disposes one public STREAM connector, then checks drain markers and successful shutdown. PowerShell selects the same scenario.

```powershell
.\run-e2e.cmd
.\run-e2e.cmd -Scenario connect
.\run-e2e.cmd -CheckStructure
```

A successful run prints `✓ connect` and `Scenarios: 1/1 passed`. Cleanup failures return a nonzero exit code.

Use `--local` or `-Local` to run an isolated server with an in-memory store and an OS-assigned port. Add `--no-build` or `-NoBuild` to reuse a local build.

Validate the project structure without starting a server.

```bash
./run-e2e.sh --check-structure
```

PowerShell uses the `-CheckStructure` switch. Changes to registrations, settings, structure, and scenarios must be made together; see [the development guide](AGENTS.md).

## Framework behavior to know

- **Waiting for DB or file I/O in a handler** — An ordinary async terminal retains the turn, while `Yield` lets other handlers on the same Spot proceed. [Guide](https://docs.zlink.systems/node/guide/server/32-execution-model/#io-worker-wait).
- **Creation that misses its deadline** — `DeadlineExceeded` and caller cancellation have distinct outcomes. [Guide](https://docs.zlink.systems/node/guide/server/22-actor/#creation-deadline).
- **Many logins at once** — Each creation for a different ID requires a Location Store round trip, so measure expected load when setting the deadline. [Guide](https://docs.zlink.systems/node/guide/server/25-location/#creation-load).
- **Sending under load** — Send waits for capacity, and the application sees the final result. [Guide](https://docs.zlink.systems/node/guide/server/33-backpressure/#send-backpressure).
- **Duplicate login** — Without a callback, a bind from another Session is accepted; reject it in the Actor duplicate-bind callback to prevent this. [Guide](https://docs.zlink.systems/node/guide/server/39-session-binding/#duplicate-session-bind). This template has no Actor or duplicate-bind callback.
- **ObjectGeneration** — `ObjectGeneration` distinguishes logical incarnations of the same ID; it is not a data version or write authority. [Guide](https://docs.zlink.systems/node/guide/server/34-activation-lifetime/#object-generation).
- **READY and Serving** — The Framework host prints `READY` after observing runtime `Serving`. [Guide](https://docs.zlink.systems/node/guide/server/12-operations/#wait-for-serving). [server/shared/hosting.ts:83](server/shared/hosting.ts); [server/shared/hosting.ts:120](server/shared/hosting.ts).

## Run multiple servers

Build once with `npm ci && npm run build`. Run `docker compose up -d location` to initialize the shared store, then run the same program in three terminals. Each process needs its own reachable `HOST_IP`. On one machine you can use loopback for all three. Set `ETCD_ENDPOINT` to the same URL on every host (default `http://127.0.0.1:2379`, namespace `zlink`).

```bash
HOST_IP=127.0.0.1 node dist/server/main.js api
HOST_IP=127.0.0.1 node dist/server/main.js room
HOST_IP=127.0.0.1 node dist/server/main.js session
```

| Layout             | Roles                          | Listeners                                                   |
| ------------------ | ------------------------------ | ----------------------------------------------------------- |
| `single` (default) | rooms, api, api-calls, players | Two loopback TCP ports assigned by the OS and `STREAM_BIND` |
| `session`          | room-calls, api-calls, players | TCP 7102 and `STREAM_BIND`                                  |
| `room`             | rooms, api-calls               | TCP 7101                                                    |
| `api`              | api                            | TCP 7201                                                    |

[server/main.ts](server/main.ts) selects the layout. [server/parts.ts](server/parts.ts) registers each role once for reuse. An unknown name fails before startup. Restart the process to change layouts. The startup line shows actual listener addresses, for example:

```text
Started layout=single store=in-memory roles=rooms,api,api-calls,players listeners=game=tcp://127.0.0.1:34555,api=tcp://127.0.0.1:34863,players=ws://127.0.0.1:7000
```

Wait for `READY <json>` before accepting clients. It gives the actual endpoints for this layout. Add game objects to `rooms` in [server/parts.ts](server/parts.ts).

After clients disconnect, write `drain` to stdin. Wait for `RELOCATION_REQUESTED`, `RELOCATED`, and `SAFE_TO_SHUTDOWN`, then write `shutdown` and verify exit code zero. `Control` owns these markers. The starter checks an empty host drain; it does not demonstrate moving connected clients or game state to another node.
