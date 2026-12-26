# MyGame development guide

## Rules for AI

Every server process in this project is a stateful ZLink node. Before writing code, decide which kind you are editing.

- A game node is not a REST server. A player's state is owned by one session-bound Actor (or the Spot that owns a shared value). Load the balance once before the first admission or match request. Use the Actor or Spot state for gameplay requests.
- Write only results to the database, one transaction per round. Check duplicate requests in Actor or Spot memory.
- While a game is running, a Spot handler never awaits a remote request or a database reply: the await holds the Spot's turn and stops every message and timer in it. When a round ends, the Spot sends one `CommitRound` with all seat balances to the API node. Publish results after the commit.
- Values many players see live in node memory or one owning Spot; values many requests update are applied by that one owning Spot. A process that does not own a value sends a request to its owner instead of writing it.
- Spots and Actors already process one message at a time. Do not guard their state with locks, semaphores or process-wide static stores, and do not update memory from database commit hooks; the writer updates its owner's memory after commit, others send a message to the owner.
- Split roles so the game can scale out from day one: game nodes host lobby and room Spots and player Actors and are the only processes you add; a shared node hosts only game-wide Instance Spots (matchmaking, game-wide values), and game nodes do not register those factories. Send and request by Spot ID only; placement is configuration. Keep shared-Spot values recoverable from room resends or a database read at startup.
- Never have two Actors or Spots wait on requests to each other inside a turn; notify with send and let the state owner decide.
- Actors move between nodes when they join a Spot or relocate. Keep all mutable Actor fields in one state record, register stateful Actors with the state-preserving relocation policy, and test that save and restore preserve every field.
- Player data reaches a Spot with the Actor that joins it; do not request it per player at Spot entry. If a Spot truly needs extra data, fetch it for all players in one request before the game starts.
- Keep game rules as synchronous domain code with no ZLink or database calls. Reach the database only through capability ports named after game events (`loadPlayer`, `commitRound`), never a generic CRUD repository. Keep the domain model (rounds, hands, wallets) separate from message DTOs and database rows, converting once at the handler and adapter boundary. Do not add pass-through layers or a service layer outside Spots and Actors.
- Decide what remains in the database if the process dies now, and how startup cleans it up. Retry only on the "being removed" reply; return other failures to the caller.
- ZLink does not restore a hard-killed owner's in-memory state on another node. If a game must survive a crash, save its committed state in the database and restore it on the new owner.
- Do not block, sleep, retry or raise timeouts in handlers; ZLink waits for remote connections. Report ZLink defects with a minimal repro instead of compensating in game code.
- Send money or reward results only after the database commit.
- One decision has one owner; find the existing one before adding another. Take test expectations from the spec, not from the implementation.

Details: [Stateful game nodes and the HTTP lobby](https://docs.zlink.systems/dotnet/guide/server/03-concepts/#10-stateful-game-nodes-and-the-http-lobby)

## Project overview

This C#/.NET 8 project is a board table server example in which players sit at a shared Table and play hands against each other. It runs a Session gateway for connections, Table hosts A and B, a matchmaker node for the Pool, an API node for player records, and Redis for player records, plus the etcd Location server. `Directory.Packages.props` pins the ZLink Framework and connector packages to `0.35.0`.

The project layout and feature procedure below describe where to add gameplay. The [README](README.md) covers prerequisites, deployment, and known issues in the public packages. [zlink.structure.json](zlink.structure.json) describes the initial node composition and scenarios; Framework and the etcd Location server manage object placement at runtime.

> **Documentation and package versions.** The [ZLink documentation](https://docs.zlink.systems/), [.NET guide](https://docs.zlink.systems/dotnet/guide/server/), [API reference](https://docs.zlink.systems/dotnet/reference/), and [agent index](https://docs.zlink.systems/llms.txt) are the public documentation entry points. When a current guide describes a newer release, check its API against the package pinned in this project.

## Development commands

Run one scenario with `./run-e2e.sh --scenario reconnect`. Close the connection only after receiving the reply to the last request. The server may miss a send that is immediately followed by close.

Default builds and e2e run nodes and the client in Docker without a host SDK. Run these commands from this directory. Start the foreground server with `./run-server.sh` or `.\run-server.cmd`. A scenario run in a second terminal attaches after `Server ready`. Ctrl+C stops the server and clears `.logs/server.json`.

```powershell
pwsh -NoProfile -File ./run-e2e.ps1 -BuildOnly
pwsh -NoProfile -File ./run-e2e.ps1
pwsh -NoProfile -File ./run-e2e.ps1 -Scenario table,reconnect,match,match-cancel,persist,update
pwsh -NoProfile -File ./run-e2e.ps1 -CheckStructure
```

Bash provides the same workflow:

```bash
./run-e2e.sh --build-only
./run-e2e.sh
./run-e2e.sh --scenario table,reconnect,match,match-cancel,persist,update
./run-e2e.sh --check-structure
```

For host process debugging, install the .NET 8 SDK and add `--local` or `-Local`. Add `--no-build` or `-NoBuild` only with an existing local Debug build. Keep canonical scenario order and assertions; compare first failures with Known issues in the README.

## Project layout and extension points

### Session gateway

`server/MyGame.Session/Program.cs` registers connection handling, and `server/MyGame.Session/PlayerSession.cs` handles connection callbacks and forwards incoming packets. A Session is a communication object for a connection; Framework provides binding to associate it with a player state object. Add authentication before binding and retain the existing typed packet relay so Framework can identify the connection for replies to that player.

### Entry and tables

An Actor is a game state object addressed by ID; `PlayerActor` in `server/MyGame.Table/PlayerActor.cs` holds the player's bound Session, loaded balance, and matchmaking progress. The relocation adapter preserves Actor state. A Spot is a state object that accepts Actors and executes shared game rules; `TableSpot` in `server/MyGame.Table/TableSpot.cs` owns seats, chips, the deck, cards, turns, and the pot, and decides admission in `OnActorJoinAsync`. Game rules and settlement belong in `TableSpot`, not in the Actor.

`server/MyGame.Table/Program.cs` registers the Entry Spot and factories for Player Actors, Tables, and the `RoomProvisioner` Instance Spot. `server/MyGame.Table/TableEntry.cs` receives the first packet and joins the Actor to a Table, and `server/MyGame.Table/Handlers.cs` holds the Table handlers and the delivery handlers that forward pushes to the client. When changing node composition, update registrations, `server/config/`, and the descriptor together so the structure check validates the same composition.

### Matchmaker and API node

`server/MyGame.Matchmaker/PoolSpot.cs` owns the matchmaking queue and offers an assignment after the `RoomProvisioner` answers `PrepareRoom` with `RoomPrepared`. Keep ticket decisions in the Pool and seat decisions in the Table.

`server/MyGame.Api/RedisPlayerRecords.cs` loads player balances and atomically writes each round with its idempotency marker. Play nodes discover the API through the shared Location Store and call it over `my-game-player-records`. The capability port and channel adapter are in `server/MyGame.Table/PlayerRecords.cs`.

### Shared contracts and hosting

`server/MyGame.Shared/Contracts.cs` defines messages and game constants shared by processes, while `server/MyGame.Shared/NodeSettings.cs` defines process settings, including the optional `TableCapacity`. `server/MyGame.Shared/GameHosting.cs` configures hosting and diagnostics, and `server/MyGame.Shared/NodeControl.cs` handles runtime control commands. Add contracts used by several processes here, and keep table state in `TableSpot` so separate processes do not independently modify the same fact.

### E2E client

`e2e/MyGame.E2E/GameClient.cs` connects through the public connector, and `e2e/MyGame.E2E/Scenarios.cs` checks results observable by the client. `e2e/MyGame.E2E/TableRun.cs` manages processes and infrastructure for each run, while `e2e/MyGame.E2E/StructureCheck.cs` validates composition. Verify new gameplay through received client results; use the [C# formatting procedure](README.md#c-formatting) before submitting changes.

## ZLink concepts in this project

### RouteMesh

A RouteMesh connects nodes that exchange messages between processes; this project uses `GameNames.WorldMesh`. The API serves `my-game-player-records` as a client-server channel and play nodes connect as clients. [Channel messaging](https://docs.zlink.systems/dotnet/guide/server/20-channel-messaging/) describes registration and calls.

### Spots and Actors

`TableEntry` is the Entry Spot that receives the first packet, and `TableSpot` is a User Spot created on demand for each table ID. The [Spot guide](https://docs.zlink.systems/dotnet/guide/server/21-spot/) describes registration and calls for these objects. `PlayerActor` is requested by the Session node with `GetOrCreate`, hosted on a Table node, and joins a table; the [Actor guide](https://docs.zlink.systems/dotnet/guide/server/22-actor/) describes Actor creation and calls.

### STREAM and Sessions

With [STREAM](https://docs.zlink.systems/dotnet/guide/server/23-stream/), which processes packets on client connections, `PlayerSession` obtains the Player Actor, binds it, and forwards the original typed packet. Actor handlers send messages to the client through the bound Session. [Session and Actor](https://docs.zlink.systems/dotnet/guide/server/24-actor-session/) describes the relationship between connections and Actors.

### Location Store

The Location Store records an object's current runtime location by ID; this project uses the etcd implementation. Application code addresses Actors and Spots by ID rather than node address, so calls can use the same ID after placement changes. The [Location guide](https://docs.zlink.systems/dotnet/guide/server/25-location/) explains location resolution.

### Actor membership

A membership change moves an Actor from one Spot to another. Admission is the target Spot's decision to accept or reject the membership request. `EnterTableHandler` requests deferred admission with `JoinSpot(...).Defer()`, `TableSpot.OnActorJoinAsync` accepts a seat or rejects a full table, and `PlayerActor.OnJoinCompletedAsync` observes the completion result. [Actor membership](https://docs.zlink.systems/dotnet/guide/server/35-actor-membership/) explains the order of admission and completion.

### Host relocation and drain

Relocation changes an object's execution host; drain moves a host's workload elsewhere so the host can shut down. Application adapters capture and restore game state, while Framework transfers workload and routes. `TableRelocation` serializes the table state, and `NodeControl` requests public host relocation and observes safe shutdown; the [Relocation guide](https://docs.zlink.systems/dotnet/guide/server/37-relocation/) explains the procedure.

## Request flow

Requests in the example game follow this path. Reading the code along this path before adding or transferring a feature locates the places to change.

1. For direct entry, the client connects to the Session node over STREAM and sends `JoinTableRequest`. `PlayerSession` checks the first packet type, calls `GetOrCreate` for the Player Actor by `playerId`, binds it to the Session, and relays the original packet.
2. A new Actor starts in the Entry Spot `TableEntry`. `EnterTableHandler` checks the identity. For first entry, it calls `GetOrCreate` for the Table and asks the Actor to load its balance and submit `JoinSpot(...).Defer()`. Entry rejects a reconnect with `not-seated`.
3. `TableSpot.OnActorJoinAsync` assigns a seat or rejects a full table. `OnJoinedActorAsync` sends `TableView` to every seated player by player ID, and `TableViewDelivery` forwards it through each Actor's bound Session. A rejected join reaches the client as `ActionRejected` from `PlayerActor.OnJoinCompletedAsync`.
4. `StartHandRequest` and `BetRequest` reach the Table's handlers (`StartHandler`, `BetHandler`). Rejections go through the requester's bound Session; deals and views go to each player by ID. The Table sends `HandResult` after the API confirms `CommitRound`. Delivery handlers forward these messages to the bound Sessions.
5. When the same player reconnects, `PlayerSession` binds the existing Actor to the new Session, and `ReconnectHandler` checks the identity and resends the current table state and the player's own cards.
6. To replace a node, `drain` in `NodeControl` requests relocation. Framework takes the table state from `TableRelocation` and restores it on another node.

## Extend this template's domain

Extend this template's domain to build a board-game server. These files own the current decisions and provide the extension points for new rules.

### Run the template first

Before adding a rule, run the build and e2e with the [Development commands](#development-commands). This confirms the starting behavior. If it fails, compare the first failure with Known issues in the [README](README.md).

### Add a game rule

1. Add typed request and result records in `server/MyGame.Shared/Contracts.cs`. Put shared integer limits and rejection reason strings there. Clients send requested actions; `TableSpot` validates them and calculates the resulting state.
   - Use nullable reference types such as `string?` or nullable value types such as `long?`. To allow omission, declare a constructor parameter default.
   - Encode 64-bit integers as decimal strings in JSON. Browser clients also send strings, for example `"handNumber": "42"`. [Message value rules](https://docs.zlink.systems/dotnet/guide/server/20-channel-messaging/#12-message-value-rules)
2. Add domain state and its decisions in `server/MyGame.Table/TableSpot.cs`. `TableState` and `PlayerSeat` hold the table state, and `TableSpot` is the only decision location for seats, chips, cards, turns, and settlement. `TableRelocation` captures this state. If a new rule depends on time, use a monotonic clock owned by `TableSpot`, pass a test clock only through its constructor, and store remaining milliseconds in relocation state.
3. Add a packet to the client allowlist in `server/MyGame.Session/PlayerSession.cs` only when clients are allowed to send it. The allowlist contains client-to-server requests; internal and server-originated packets receive `packet-not-allowed`.
4. Add client-observable checks in `e2e/MyGame.E2E/Scenarios.cs`. Keep `table`, `reconnect`, and `update` behavior, and update the scenario table in the [README](README.md) and `run.scenarios` in `zlink.structure.json` together when adding a scenario ID.

Judge results by replies and events received from the client. Rejected actions leave values, sequences, and cooldowns unchanged. A rejection uses `ActionRejected(Reason, RetryAfterMs)`; wait only for a positive server-provided delay. Do not use fixed sleeps or longer deadlines to make a check pass.

To rename roles such as Table, update the type names, `GameNames`, `server/config/`, and `zlink.structure.json` together. Keep the `update` scenario and use message flow in [Debugging](#debugging) to find the first failed transition.

## Development considerations

### State and message contracts

Use public NuGet packages at the centrally pinned versions, and keep project references between this project's own modules. Process typed messages with the default Framework JSON serializer so processes use the same contract. Limit direct serialization in relocation adapters to application state, keeping management of Framework execution state separate from game state.

Manage each game fact in the object responsible for changing it. Seats, chips, cards, the turn, and the pot belong to `TableSpot`; `PlayerActor` carries the last committed balance for admission and updates it from the settlement the Table sends. Send to the player ID of a Table seat, and keep no copy of Actor references. Deliver replies inside a request handler through the `BoundSession` of the Actor the handler receives, and deliver other pushes by player ID through the public Actor client to a delivery handler that forwards them to the bound Session. Sessions forward packets after authentication and binding; the Table decides game outcomes.

### Asynchronous execution and lifecycle

Await public asynchronous calls as the template does, and avoid `.Wait()`, `.Result`, or synchronous I/O that blocks handler execution. Since `SpotWide` limits execution over the same state, do not protect that state again with another lock or queue. Awaiting can retain the turn, so do not await work that requires that turn to finish, such as a request back to the same Spot; perform long-running work outside handlers. The [Execution model](https://docs.zlink.systems/dotnet/guide/server/32-execution-model/) explains these execution boundaries.

Create tables with `GetOrCreate` and move Actors with `JoinSpot(...).Defer()` and the public completion callback, and use relocation with runtime observations for host shutdown, so request acceptance is not mistaken for completion. `TableSpot` is an application-created User Spot; [Activation and lifetime](https://docs.zlink.systems/dotnet/guide/server/34-activation-lifetime/) explains creation and initialization. The runner sets `TableCapacity` through the public stable-type limit; a node with the limit reached accepts no further tables, so do not rely on a fixed table-to-node assignment.

### Reconnection and failure handling

Set `reconnect: true` in `JoinTableRequest` when resuming a previously assigned seat. The Actor’s existing Table membership handles the request. Entry responds with `ActionRejected` (`not-seated`) when membership is missing. Discard the previous table ID and return to table selection. Omit `reconnect` or send `false` for first entry.

Reconnect with the same Actor ID and bind the new Session to continue using the existing seat and game state. Framework manages current placement, so do not add an application route cache or reset game state during reconnect. Backpressure is the behavior that delays or rejects calls when processing capacity is unavailable; observe the public results described in the [Backpressure guide](https://docs.zlink.systems/dotnet/guide/server/33-backpressure/).

Investigate Framework failures using actual replies, events, and lifecycle results. Internal APIs, reflection, raw frames, private codecs, extra pollers, fixed sleeps, transport retries, increased deadlines, and weakened assertions do not verify the failing public operation and must not be added as fixes. Write code comments in English and exclude execution and build artifacts in `.logs/`, `bin/`, and `obj/` from commits.

## Debugging

### Logs for each run

`ServerHost.cs` holds `.logs/server.lock` while it runs and publishes the STREAM endpoint in `.logs/server.json` after startup. `run-e2e` uses the running server for `table`, `reconnect`, `match`, `match-cancel`, and `persist`. The `update` scenario and the fresh-deployment check within `reconnect` run in isolation. Ctrl+C removes the endpoint file and stops the nodes, Location server, and player-records Redis started by the runner. Set `ZLINK_REDIS_TEST_ENDPOINT=host:port` to use an existing Redis instance in local or foreground mode.

Preserve the first failing run and read its logs before deciding whether to run it again. An intermittent failure is an observed defect; a subsequent pass does not invalidate it. `.logs/run-<id>/` contains effective settings written by `TableRun.cs` at node startup and logs for each node.

Settings files are `api.json`, `matchmaker.json`, `session.json`, `table-a.json`, and `table-b.json`; a replaced node uses the `-replacement` suffix, such as `table-a-replacement`. `ManagedProcess.cs` records diagnostic stderr in `<node>.err.log` and readiness/control stdout in `<node>.out.log`. Location server and Redis logs are `locations-start.log`, `location-port.log`, `locations.log`, `redis-port.log`, and `location-stop.log`; local build output is in `.logs/run-build-<id>/build.log`. Docker build, Redis, and outer cleanup logs are in `.logs/docker-<project>/`.

### Diagnostic levels

`GameHosting.cs` enables message flow, which records the stages from message receipt to completion, with this setting.

```csharp
options.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
```

`Normal` records receive, dispatch, and completion stages and errors. Use `Detailed` for timing detail, and also enable `IncludeMessageSizes(true)` for size recording. Detailed recording adds cost, so use it for the required investigation scope.

`NodeSettings.cs` defines no diagnostics JSON key, so change the hosting call, rebuild, and restart to apply startup settings. The package exposes `IZLinkDiagnosticsRuntime.Level` and `SetLevelAsync` for runtime changes, but this project's stdin controls do not expose them. The property setter blocks, so use the asynchronous method inside Framework handlers and callbacks. [Monitoring](https://docs.zlink.systems/dotnet/guide/server/26-monitoring/) and [Observability diagnostics](https://docs.zlink.systems/dotnet/reference/08-observability-diagnostics/) describe diagnostic records and settings.

### Message flow investigation

`GameHosting` writes console logs to stderr, so inspect message flow in node `.err.log` files; the template creates no separate `.flow` file. A record's `flow` value identifies a message across nodes, and `corr` relates request and reply records. Records begin with `zlink flow:`; failures have `outcome=failed`, `error_type`, and `error_message`.

Read the failure fields and preceding stage together without filtering categories out. Flow IDs differ between runs, so compare passing and failing runs by logical operation, Actor ID, and stage order to find the first missing or failed stage. If startup fails before message flow recording, preserve the startup exception and stack.

### Supplementary tracing and cleanup

In local process mode, set supplementary Spot discovery tracing in the parent environment before starting nodes. Docker nodes do not inherit host environment variables. In PowerShell, use this environment variable.

```powershell
$env:ZLINK_DEBUG_FRAMEWORK_SPOT_DISCOVERY = "1"
```

The value applies to child processes started from that environment; preserve stderr alongside message flow. In Bash, set the same variable as follows.

```bash
export ZLINK_DEBUG_FRAMEWORK_SPOT_DISCOVERY=1
```

`ZLINK_DEBUG_FRAMEWORK_SPOT_DISCOVERY` is a version-specific diagnostic switch in the public `0.35.0` package, so do not use it as a routing API. Let the runner clean up its own processes and Compose project, preserve cleanup failures, and avoid stopping unrelated processes or containers.

## Reporting ZLink defects

### Identifying a defect

A ZLink defect is a case where a public API called as documented produces a result that differs from the documentation. First compare your API usage with the public guides and samples linked above to rule out an application usage error. If the usage is correct, report an issue instead of adding a workaround, and keep the scenario assertions unchanged. A workaround hides the defect and stays in the code after you upgrade to a fixed package, where it changes behavior.

### Checking existing issues

Before filing, search both open and closed [ZLink issues](https://github.com/zlinksystems/zlink/issues?q=is%3Aissue) by error message, exception type, and API name. If the same defect is already reported, add your environment and logs to that issue instead of opening a new one. If it matches a closed issue, find the package version that contains the fix in that issue, raise the pinned version in this project, and run again.

### Issue body

The body follows the issue template of the ZLink repository. Copy the following form and fill it in.

```markdown
# Issue description
<scenario and the public operation that fails>

# Environment
* zlink version: <package versions from Directory.Packages.props>
* OS: <OS, .NET runtime version>

# Minimal test code / Steps to reproduce the issue
1. <commands or minimal code using public APIs only>

# What's the actual result? (include assertion message & call stack if applicable)
<first failing node-log excerpt, exception and stack, flow/corr records>

# What's the expected result?
<observable result the guide or reference documents>
```

Reduce the reproduction to the minimal code or commands that keep only the failing public call, not this whole project. Paste only the first failing log section and the step before it; attach the full log as a file when it is needed. State when startup failed before flow recording.

> **Issues are public.** Remove tokens, internal host names, and personal data from logs and settings before filing.

### Filing procedure

A coding agent drafts the issue body and shows it to the developer, and the developer confirms it before it is filed. An issue is published in an external repository, so do not file one without the developer's confirmation. With the GitHub CLI, file the confirmed body file as follows.

```bash
gh issue create --repo zlinksystems/zlink --title "<area>: <observed failure>" --body-file issue.md
```

Put the language and the failing behavior in the title (for example, `framework(dotnet): Spot startup fails with empty SpotId`). Record the filed issue number in the README Known issues so the project keeps the place to re-verify when a fixed package is released.

## Client connection

The [README client connection section](README.md#client-connection) owns the shared client installation table and minimal C# example. The Session `players` listener defaults to `ws://127.0.0.1:0` in `server/config/session.json` (WebSocket root path `/`, OS-assigned port). Use its actual STREAM address from `READY`; mesh, the Location server, and Redis are internal endpoints. External clients need a running deployment with a reachable interface and exposed port; HTTPS web clients require `wss://`.

Send `JoinTableRequest(playerId, tableId)` first and receive `TableView` as a push. Register push handlers before sending with `Send(...).Async(ct)`; do not turn admission into request/reply. Request `SessionInfoRequest` only after Actor binding. Retain the default typed JSON path and validate identity before binding when adding authentication.

Match connector versions to `Directory.Packages.props` `PackageVersion` entries `Zlink.Framework` and `Zlink.Stream.Connector` (`Version` attributes); check examples against the public connector source and pinned package. Preserve the endpoint, HTTP preconditions, packet names, and push/reply distinction when updating the README.
