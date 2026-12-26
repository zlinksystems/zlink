# MyGame board tables

[한국어](README.ko.md)

This project runs a Session node, Table nodes, a Matchmaker node with the Pool Instance Spot, and an API node with the Actor DB. Players can queue for a match or join a table by ID. A TypeScript e2e client uses the public stream connector to verify matching, the game, reconnection, and node replacement. Add game rules at the extension points described in [AGENTS.md](AGENTS.md).

```mermaid
flowchart LR
    players[Players] -->|STREAM| session[Session node]
    session -->|relay| table[Play / Table node ×N]
    table -->|MatchRequest and EnterReport| matchmaker[Matchmaker node / Pool Instance Spot]
    matchmaker -->|PrepareRoom and CommitRoom| table
    table -->|RoomPrepared| matchmaker
    table -->|ClientServer Channel| api[API node / Actor DB]
    api -->|Player records| redis[(Redis)]
    table -->|Location / lease| location
    matchmaker -->|Location / lease| location
```

## Prerequisites

- Local process debugging: Node.js 22 or later with npm. The supported range of public binding 1.26.0 is `>=22`.
- Docker Engine with Docker Compose v2, reachable from the current shell.
- PowerShell 7 on Windows; Bash on Linux and WSL.
- A Windows x64 or Linux x64 environment supported by the published native binding.

The Framework package is pinned to `0.34.0` and the binding to `1.26.0`. Copy only this directory and install from the public npm registry.

## Build

```sh
./run-e2e.sh --build-only
```

```powershell
pwsh -NoProfile -File ./run-e2e.ps1 -BuildOnly
```

This compiles TypeScript and generates the Framework default typed JSON schema from the contract DTOs. The server loads the generated schema through the public `ZLinkPacket` registration path. `--build-only` also runs the nine domain checks and prints `Domain checks: 9/9`; it does not start nodes. Do not add per-message codecs.

## Local server

Start the server in one terminal from this directory. It builds using `npm ci`, starts Redis in Docker and runs the Session, Table, Matchmaker and API nodes as local Node.js processes.

```sh
./run-server.sh
```

```powershell
.\run-server.cmd
```

Wait for `Server ready: ws://127.0.0.1:<port>`, then use that URL in the client. The server writes the endpoint to `.logs/server.json` and prints the path to the node logs. It stays in the foreground. Ctrl+C stops its nodes and Redis and removes the state file. On Windows, the CMD wrapper starts PowerShell 7 with UTF-8 console output and restores the original code page when it exits.

## Client connection

### Endpoint and first packet

Connect game clients to the Session node's `players` STREAM listener. Its default configuration in `server/config/session.json` is `ws://127.0.0.1:0`: WebSocket on loopback, with port `0` asking the OS to assign a free port and no application path (the WebSocket URL uses `/`). The Session process prints `READY {"id":"session","endpoint":"..."}` with the actual listening endpoint. Use the URL printed by `run-server` or the endpoint in that READY record. Table mesh, Location server, and Redis endpoints are not client endpoints.

The default listener is reachable from the same host/network namespace. Docker e2e nodes share the runner's network namespace; the runner removes its nodes when it finishes. To connect an external game client, keep a deployment running, configure `streamEndpoint` with a reachable interface and port, and expose that port when using containers. Use the server's reachable host in the client URL. Browsers can use this WebSocket listener; an HTTPS page needs a secure `wss://` deployment, which the default configuration does not provide.

The first application packet is `JoinTableRequest{playerId, tableId}` for direct join or `FindMatch{playerId}` for matchmaking. Send it with `send(...).submit()`, as `e2e/client.mts` does. Register receivers before sending. A match request returns `MatchQueued{ticketId}`. After both players enter their assigned room, each receives `MatchFound{ticketId, roomId, seat}` followed by the table view. To leave the waiting queue, send `CancelMatch{ticketId}` and read `MatchCancelled{ticketId, reason}`. A waiting player can reconnect within 15 seconds and keep the same ticket. Successful seating produces a `TableView` containing `tableId`, `nodeId`, `yourSeat`, `handNumber`, `inHand`, `turnSeat`, `pot`, and `seats`. `ActionRejected` reports a rejected action. After joining, `SessionInfoRequest` can use `request(...).submit()` to receive `SessionInfo` (`sessionId`, `actorId`, `objectGeneration`). Validate identity before binding in a production game.

Set `reconnect: true` in `JoinTableRequest` when resuming a previously assigned seat. The Actor’s existing Table membership handles the request. Entry responds with `ActionRejected` (`not-seated`) when membership is missing. Discard the previous table ID and return to matchmaking with `FindMatch` on the bound Session. Omit `reconnect` or send `false` for first entry.

### Matchmaking

Send `FindMatch{playerId}` and receive `MatchQueued{ticketId}`. Once both players enter the assigned table, each receives `MatchFound{ticketId, roomId, seat}` followed by `TableView`. The two players receive the same `roomId` and different seats. Send `CancelMatch{ticketId}` while waiting to receive `MatchCancelled{ticketId, reason}`. Use the same gameplay messages as for direct join.

The Matchmaker node registers the Pool Instance Spot factory. Play nodes address `pool-board` as an Instance Spot, and the first request activates it. The Pool checks the queue on arrival and every 500 ms. It reserves the two longest-waiting tickets. The Pool records the pair as preparing and sends `PrepareRoom` to the Play nodes’ `room-provisioner-board` Instance Spot. That Spot creates the Table User Spot and forwards `PrepareRoom` to it. The Table sends `RoomPrepared` to the Pool, which handles it in a new turn. On success, the Pool moves the assignment to awaiting entry and sends `MatchAssigned` to both Players. A failed or expired preparation releases the tickets back to the queue. Both players must report successful entry within 10 seconds of reservation. The Table admits only the assigned players. The Pool cancels a waiting ticket after 15 seconds disconnected (`disconnected`) or 120 seconds in the queue (`expired`).

### Player records

A Table node calls `LoadPlayer` over the ClientServer Channel before a Player Actor first takes a seat. The Actor keeps the loaded chips. The API node creates missing records with the default chips and stores them in Redis under the deployment prefix followed by `players:`. After a hand settles, the Table sends all seat balances in one `CommitRound` request. The API writes them in one transaction, deduplicated by table ID and hand number. The Table sends the results to the players after the API replies.

### Connector installation

All clients below use the Session WebSocket endpoint and this template's packet names, rather than the Engine Lobby sample packets. Use the connector version pinned by `package.json` dependencies `@zlink-systems/framework` and `@zlink-systems/stream-connector`; replace `<version>` in the commands with that release. The linked guides may describe newer versions; engine installation instructions are in the linked repository READMEs.

| Client                             | Connector installation                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Documentation guide                                                                                                                                                          |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Unity                              | Native/Editor: restore `Zlink.Stream.Connector` with NuGetForUnity. WebGL: add the `com.zlink.stream-connector.webgl` UPM Git package; include only the connector assembly for the active target. See the [Unity README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Unity/README.md) and its package manifest.                                                                                                                                | [.NET engine integration](https://docs.zlink.systems/dotnet/guide/stream-connector/12-engine-integration/)                                                                   |
| Unreal                             | Copy `framework/languages/cpp/connector/engines/unreal` into `Plugins/ZLinkStreamConnector`, then package the native connector under `ThirdParty/ZLink` as described in the [Unreal README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Unreal/README.md).                                                                                                                                                                                     | [C++ engine integration](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/)                                                                       |
| Godot                              | .NET: add the NuGet package `Zlink.Stream.Connector` and run `dotnet restore`; see the [C# README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Godot/csharp/README.md). GDExtension: build the C++ Godot adapter against the framework prebuilt and matching `godot-cpp`; see the [C++ README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Godot/cpp/README.md). The .NET sample does not support Web export. | [.NET](https://docs.zlink.systems/dotnet/guide/stream-connector/12-engine-integration/), [C++](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/) |
| Cocos Creator                      | Web target: `npm install @zlink-systems/stream-connector@<version>`; see the [Cocos Creator README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/CocosCreator/README.md). This package does not provide a Creator native adapter.                                                                                                                                                                                                               | [TypeScript engine integration](https://docs.zlink.systems/node/guide/stream-connector/12-engine-integration/)                                                               |
| Axmol                              | Copy `framework/languages/cpp/connector/engines/axmol` into `third_party/zlink_axmol_connector` and link `zlink::stream_connector` from the installed C++ framework package; see the [Axmol README](https://github.com/zlinksystems/zlink/blob/main/framework/languages/engines/Axmol/README.md).                                                                                                                                                                              | [C++ engine integration](https://docs.zlink.systems/cpp/guide/stream-connector/12-engine-integration/)                                                                       |
| Web browser (TypeScript connector) | `npm install @zlink-systems/stream-connector@<version>`; import the package root in the browser build. Use `ws://` or `wss://`, subject to the page's security policy.                                                                                                                                                                                                                                                                                                          | [TypeScript connector](https://docs.zlink.systems/node/guide/stream-connector/)                                                                                              |
| C++                                | Install the C++ framework prebuilt containing the connector; use `find_package(zlink_stream_connector_cpp CONFIG REQUIRED)` and link `zlink::stream_connector`.                                                                                                                                                                                                                                                                                                                 | [C++ connector](https://docs.zlink.systems/cpp/guide/stream-connector/)                                                                                                      |
| C#/.NET                            | `dotnet add package Zlink.Stream.Connector --version <version>`                                                                                                                                                                                                                                                                                                                                                                                                                 | [.NET connector](https://docs.zlink.systems/dotnet/guide/stream-connector/)                                                                                                  |
| Java                               | Add Maven/Gradle dependency `systems.zlink:zlink-stream-connector:<version>`.                                                                                                                                                                                                                                                                                                                                                                                                   | [Java connector](https://docs.zlink.systems/java/guide/stream-connector/)                                                                                                    |
| Kotlin                             | Add `systems.zlink:zlink-stream-connector:<version>` and `systems.zlink:zlink-framework-kotlin:<version>` for the coroutine wrapper.                                                                                                                                                                                                                                                                                                                                            | [Kotlin connector](https://docs.zlink.systems/kotlin/guide/stream-connector/)                                                                                                |
| Node                               | `npm install @zlink-systems/stream-connector@<version>`; use the package root and Node.js 22 or later.                                                                                                                                                                                                                                                                                                                                                                          | [Node connector](https://docs.zlink.systems/node/guide/stream-connector/)                                                                                                    |

### One join and its response

Save this as `e2e/connect-once.mts` in a copy of the template, run `npm run build`, then run `node dist/e2e/connect-once.mjs <actual-session-endpoint>` while the Session, Table nodes, and Redis are running. Use the deployment started by `run-server` and pass its printed URL. Choose a fresh player/table ID for this example. The JSON codec leaves contract int64 values such as `handNumber`, `pot`, and seat `chips` as decimal strings on receipt; this example reads only `tableId` and `yourSeat`. See `e2e/client.mts` for integer conversion and the complete game flow.

```typescript
import {
  zlinkStreamConnectorFactory,
  zlinkStreamJsonCodec,
  ZlinkStreamDispatchMode
} from '@zlink-systems/stream-connector';
import { JoinTableRequest } from '../server/shared/messages.js';

const endpoint = process.argv[2];
if (!endpoint) throw new Error('Pass the actual Session endpoint from READY');
const connector = zlinkStreamConnectorFactory.create({
  endpoint,
  codec: zlinkStreamJsonCodec,
  dispatchMode: ZlinkStreamDispatchMode.Immediate,
  reconnect: { enabled: false }
});

try {
  await connector.connect();
  const response = new Promise<{ tableId: string; yourSeat: number }>((resolve, reject) => {
    connector.on<{ tableId: string; yourSeat: number }>('TableView', (message) => {
      resolve(message.payload);
    });
    connector.on('ActionRejected', () => reject(new Error('Join rejected')));
    connector.onErrorReceived((error) => reject(new Error(error.message)));
    connector.onDisconnected(() => reject(new Error('Disconnected before TableView')));
  });
  const [, view] = await Promise.all([
    connector.send(new JoinTableRequest('guide-player', 'guide-table')).submit(),
    response
  ]);
  console.log(`Joined ${view.tableId}, seat ${view.yourSeat}`);
} finally {
  await connector.close();
}
```

## E2E scenarios

Run E2E in a second terminal. The scripts connect to a server started by `run-server` when `.logs/server.json` identifies a live, ready server. The default attached run executes `table`, `reconnect`, `match` and `match-cancel`. Stop the server before running the isolated Docker suite, which also runs `update` and `persist`. These scenarios restart or replace Table processes.

```sh
./run-e2e.sh
./run-e2e.sh --scenario match,match-cancel
```

```powershell
.\run-e2e.cmd
.\run-e2e.cmd -Scenario match,match-cancel
```

Use `--attach` or `-Attach` to require a running server. PowerShell 7 can also run `run-e2e.ps1` or `run-server.ps1` directly when the execution policy permits it.

### Isolated run

Docker runs the e2e runner and each node in containers. All roles use one image; the runner image adds Docker CLI 28.5.1. `NODE_IMAGE` pins `node:22.20.0-trixie` with a slim runtime and the native binding's OpenSSL dependency. Nodes share the runner network namespace, preserving loopback listeners and OS-assigned ports. Configuration is copied with `docker cp`; stdin/stdout controls use `docker start -a -i`. Each invocation owns a unique Compose project, network and image tags. Cleanup failures return exit code 1, and shared Docker build cache remains available.

Build and outer cleanup logs are in `.logs/docker-<project>/`; node configuration, stdout and message-flow stderr remain in `.logs/run-<id>/`. For local process debugging, install Node.js 22 or later and npm, then run `./run-e2e.sh --local` or `pwsh -NoProfile -File ./run-e2e.ps1 -Local`. Add `--no-build` or `-NoBuild` to reuse an existing local build. Redis remains in Docker.

After the structure check, the isolated runner starts Redis and a per-run Location server and writes the generated configuration, including the node endpoints, Location server endpoint, and Redis key prefix, under `.logs/run-<id>/`. After the nodes report `READY`, the runner executes the scenarios and removes the processes and Compose project it started.

Both modes print a heading and a pass or fail line for each scenario, followed by `Scenarios: N/M passed`. The isolated runner also prints `Domain checks: 9/9`. The runner writes failure details, node stderr and client JSONL under each run's log directory. A scenario or cleanup failure returns exit code 1. Nodes export message-flow diagnostics to stderr through OpenTelemetry.

### Scenario coverage

| Scenario       | Verified behavior                                                                                                                                                                                                                                                                                                                                         |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `table`        | Seats, chips, private cards, and settlement. The Session rejects a client-sent `HandResult`; out-of-turn, `integer-out-of-range`, and insufficient-chip bets are also rejected with `retryAfterMs: 0`. Each rejection leaves the table state unchanged. Settlement reports `cardCount: 0` for every seat, and a private-hand query returns an empty list. |
| `reconnect`    | The new Session keeps the same Actor and seat, receives the current hand, and settles with every hand cleared. A post-settlement private-hand query is empty.                                                                                                                                                                                             |
| `match`        | Two players receive the same dynamically assigned room, take distinct seats, and settle a hand.                                                                                                                                                                                                                                                           |
| `match-cancel` | A waiting player reconnects and cancels the same ticket. Two other players then match and settle a hand.                                                                                                                                                                                                                                                  |
| `update`       | Both clients retain their connection and game state through relocation. The hand settles on the replacement node with every hand cleared; a post-settlement private-hand query is empty. The replacement then hosts a new table.                                                                                                                          |
| `persist`      | Both players settle a hand. After the Table processes restart, newly created Actors with the same player IDs load the settled chips. The previous table ID returns `not-seated` on reconnect before a fresh join.                                                                                                                                         |

The runner executes these scenarios in the order listed in `zlink.structure.json`.

The Node contract represents `handNumber`, bet `amount`, `chips`, and `pot` as `bigint`. The default Framework JSON serializer carries those `int64` values as decimal strings. `ActionRejected.retryAfterMs` is an `int32` JSON number.

To check only the structure, run `./run-e2e.sh --check-structure` or `pwsh -NoProfile -File ./run-e2e.ps1 -CheckStructure`. The checker validates the actual structure and configuration files and does not run its own self-tests.

## Framework behavior to know

- **Waiting for DB or file I/O in a handler** — An ordinary async terminal retains the turn, while `Yield` lets other handlers on the same Spot proceed. [Guide](https://docs.zlink.systems/node/guide/server/32-execution-model/#io-worker-wait).
- **Creation that misses its deadline** — `DeadlineExceeded` and caller cancellation have distinct outcomes. [Guide](https://docs.zlink.systems/node/guide/server/22-actor/#creation-deadline). [server/session/session.ts:49](server/session/session.ts#L49).
- **Many logins at once** — Each creation for a different ID requires a Location Store round trip, so measure expected load when setting the deadline. [Guide](https://docs.zlink.systems/node/guide/server/25-location/#creation-load).
- **Sending under load** — Send waits for capacity, and the application sees the final result. [Guide](https://docs.zlink.systems/node/guide/server/33-backpressure/#send-backpressure). [server/session/session.ts:32](server/session/session.ts#L32).
- **Duplicate login** — Without a callback, a bind from another Session is accepted; reject it in the Actor duplicate-bind callback to prevent this. [Guide](https://docs.zlink.systems/node/guide/server/39-session-binding/#duplicate-session-bind). This template keeps the default (accepts the new Session).
- **ObjectGeneration** — `ObjectGeneration` distinguishes logical incarnations of the same ID; it is not a data version or write authority. [Guide](https://docs.zlink.systems/node/guide/server/34-activation-lifetime/#object-generation). [server/session/session.ts:61](server/session/session.ts#L61).
- **READY and Serving** — The Framework host prints `READY` after observing runtime `Serving`. [Guide](https://docs.zlink.systems/node/guide/server/12-operations/#wait-for-serving). [server/shared/hosting.ts:86](server/shared/hosting.ts); [server/shared/hosting.ts:134](server/shared/hosting.ts).
- **Table process killed** — If the process hosting a Table dies without shutting down gracefully (for example, after SIGKILL), the Framework does not automatically restore that Table on another node, and requests to it end with `Unavailable`. The Session returns this failure to the client as `ActionRejected("actor-unavailable", 0)` for packets sent as requests. One-way sends will receive the same response after the Framework fix (#5462). A planned drain uses relocation to move the game in progress. To continue a game after a hard kill, the application must save the seats, chips, and betting state of the active hand in the DB and restore them in the new Table. The e2e `persist` scenario stops the Table with a graceful shutdown to verify this response. [Guide](https://docs.zlink.systems/node/guide/server/34-activation-lifetime/).

## Relocation timing

The isolated `update` scenario uses the published Framework 0.34.0 packages.

Message Follow is explicitly configured for 30 seconds. The `SAFE_TO_SHUTDOWN` observation budget is that period plus the existing relocation budget. Update waits for replacement `READY`, then asserts that the replacement hosts the new table and completes a hand.

## Deployment sequence

1. Prepare Redis for the API node (`redisEndpoint` and a deployment-specific unique `keyPrefix`) and start a Location server (`locationEndpoint` and `locationNamespace`, default `zlink`) for every node.
2. Start the API with `node dist/server/api/main.js server/config/api.json`. Set `apiBindHost` and, if needed, the `apiAdvertiseHost` reachable by Table nodes.
3. Start Table A and B with `node dist/server/table/main.js server/config/table-a.json` and `table-b.json`. Set mutually reachable `meshEndpoint` values.
4. Start the Matchmaker with `node dist/server/matchmaker/main.js server/config/matchmaker.json`.
5. Start Session with `node dist/server/session/main.js server/config/session.json`. The external client `streamEndpoint` is a `ws://` endpoint, or a `wss://` endpoint if the public contract supports it.
6. Confirm `READY` from each process. Operational control uses the standard input commands `drain` and `shutdown`. For a Table drain, confirm `RELOCATION_REQUESTED`, `RELOCATED`, and `SAFE_TO_SHUTDOWN` in that order before shutting down.

The Docker E2E runner starts all node roles from the structure descriptor. For Compose deployment, build `node-image` using the `docker` profile. Set `MY_GAME_MATCHMAKER_CONFIG` and `MY_GAME_API_CONFIG` to configurations with reachable endpoints, then start `matchmaker` and `api` using the `deployment` profile in the same Compose project.

The default configuration uses loopback automatic ports. In production, specify reachable node, Location server, and Redis endpoints explicitly. The Framework decides placement and route updates for the Table stable type.

## Extension points and verification

`server/table/domain/table-state.ts` owns the game rules and the application snapshot. The Framework handlers and the relocation adapter are in `server/table/infrastructure/`. To add Session authentication, validate the player identity in the first `JoinTableRequest` or `FindMatch`. The current playerId is an e2e input; no product authentication is included.

The MatchRule in `server/matchmaker/domain/` selects pairs in arrival order. Rating constraints extend that rule. A competitive acceptance step belongs before the Pool commits an assignment.

```sh
npm run typecheck
npm run lint
npm run format:check
node --test dist/e2e/domain.test.js
```

The runner reports `Domain checks: 9/9` after all seven domain checks pass.

When extending, follow the public API boundaries and state ownership rules in [AGENTS.md](AGENTS.md).

## Windows

The runner starts child processes with `windowsHide: true`. Run it in PowerShell 7; no Unix shell is required. The project includes a native addon, so check the Node support range and the CPU architecture. The project does not use an npm install at the repository root or a local package feed.

The isolated e2e runner sets each Table node's optional `tableCapacity` to the number of selected scenarios excluding `persist` through the public Table stable-type limit. Each scenario before update retains one table. After update drains the source, the surviving node is at capacity, so the replacement hosts the new table. Both new players must observe the replacement node ID. Omitted or zero capacity leaves deployment capacity unlimited. Entry Spots run on the Table nodes, and the fixed Pool Instance Spot runs on the Matchmaker node.

## Known issues

Drain confirmation takes about 30 seconds, so a turn clock may expire during the wait. For an update scenario in a game with turn clocks, finish the round before relocating it. Verify that relocation preserves the remaining time in a domain check with a controlled clock.
