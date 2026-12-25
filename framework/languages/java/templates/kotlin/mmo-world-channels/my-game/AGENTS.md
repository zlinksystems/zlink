# MyGame development guide

## Template reference

This template is a reference. To build a new game, create a new project and design its nodes, Spots, Actors and messages for that game, using this template's structure and rules as reference; do not rename or edit this template in place into the game.

## Local execution

Start the local deployment with `./run-server.sh` or `.\run-server.cmd`. From another terminal run `./run-e2e.sh` or `.\run-e2e.cmd`. The e2e runner attaches when the server is ready and otherwise starts an isolated Docker deployment. The `update` scenario replaces a play node and requires an isolated run. Use `--isolated` or `-Isolated` to force isolation. Stop the local server with Ctrl+C.

Node stdout, stderr, message flow and scenario failure details are under `.logs/run-<id>/`. Follow the paths printed by both commands when diagnosing an attached run.

## Rules for AI

Every server process in this project is a stateful ZLink node. Before writing code, decide which kind you are editing.

- A play node hosts Spots. A session-bound Actor owns the player's state, and a Spot owns shared state. Load it once on connect; do not read the database while handling a request.
- Write only results to the database, one transaction per round. Check duplicate requests in Actor or Spot memory.
- While a game is running, a Spot handler never awaits a remote request or a database reply: the await holds the Spot's turn and stops every message and timer in it. When a round ends, the Spot writes the results of all its Actors in one transaction, then tells each Actor after the commit.
- Values many players see live in node memory or one owning Spot; values many requests update are applied by that one owning Spot. A process that does not own a value sends a request to its owner instead of writing it.
- Spots and Actors already process one message at a time. Do not guard their state with locks, semaphores or process-wide static stores, and do not update memory from database commit hooks; the writer updates its owner's memory after commit, others send a message to the owner.
- Split roles so the game can scale out from day one: play nodes host lobby and room Spots and player Actors and are the only processes you add; a dedicated play node hosts only game-wide Instance Spots (matchmaking, game-wide values), and the lobby and room hosts omit those factories. Send and request by Spot ID only; placement is configuration. Keep shared-Spot values recoverable from room resends or a database read at startup.
- Never have two Actors or Spots wait on requests to each other inside a turn; notify with send and let the state owner decide.
- Actors move between nodes when they join a Spot or relocate. Keep all mutable Actor fields in one state record, register stateful Actors with the state-preserving relocation policy, and test that save and restore preserve every field.
- Player data reaches a Spot with the Actor that joins it; do not request it per player at Spot entry. If a Spot truly needs extra data, fetch it for all players in one request before the game starts.
- Keep game rules as synchronous domain code with no ZLink or database calls. Reach the database only through capability ports named after game events (`loadPlayer`, `commitRound`), never a generic CRUD repository. Keep the domain model (rounds, hands, wallets) separate from message DTOs and database rows, converting once at the handler and adapter boundary. Do not add pass-through layers or a service layer outside Spots and Actors.
- Decide what remains in the database if the process dies now, and how startup cleans it up. Retry only on the "being removed" reply; return other failures to the caller.
- Do not block, sleep, retry or raise timeouts in handlers; ZLink waits for remote connections. Report ZLink defects with a minimal repro instead of compensating in game code.
- Send money or reward results only after the database commit.
- One decision has one owner; find the existing one before adding another. Take test expectations from the spec, not from the implementation.

Details: [Responsibilities of Play and API Nodes](https://docs.zlink.systems/kotlin/guide/server/03-concepts/#10-stateful-game-nodes-and-the-http-lobby)

## Project overview

This Kotlin project (Kotlin 2.3.21 on a Java 25 toolchain, built with Gradle) is an MMORPG example with two independent worlds, each with switchable field channels. It runs an accounts API node that lists the worlds over HTTP, two Session nodes (`sessionA` and `sessionB`), three play nodes (channel) (`channelA1`, `channelA2`, and `channelB`), a Location server per world for object locations, and a Redis per world for player gold. `build.gradle.kts` pins the ZLink Framework packages to `0.34.2` (`frameworkVersion`) and the ZLink binding to `1.26.0` (`bindingVersion`).

The project layout and feature procedure below describe where to add gameplay. The [README](README.md) covers prerequisites, deployment, and known issues in the public packages. [zlink.structure.json](zlink.structure.json) describes the initial node composition and scenarios; Framework and the Location server manage object placement at runtime.

> **Documentation and package versions.** The [ZLink documentation](https://docs.zlink.systems/), [Kotlin guide](https://docs.zlink.systems/kotlin/guide/server/), [API reference](https://docs.zlink.systems/kotlin/reference/), and [agent index](https://docs.zlink.systems/llms.txt) are the public documentation entry points. When a current guide describes a newer release, check its API against the packages pinned in `build.gradle.kts`.

## Development commands

Run one scenario with `./run-e2e.sh --scenario worlds`. Close the connection only after receiving the reply to the last request. The server may miss a send that is immediately followed by close.

Default builds and e2e run nodes and the client in Docker without a host JDK. Run these commands from this directory.

```powershell
.\run-e2e.cmd -BuildOnly
.\run-e2e.cmd
.\run-e2e.cmd -Scenario worlds,channel,reconnect,update
.\run-e2e.cmd -CheckStructure
```

Bash provides the same workflow:

```bash
./run-e2e.sh --build-only
./run-e2e.sh
./run-e2e.sh --scenario worlds,channel,reconnect,update
./run-e2e.sh --check-structure
```

For host process debugging, install JDK 25 and add `--local` or `-Local`. Add `--no-build` or `-NoBuild` only together with `--local`/`-Local` and an existing local build. Keep canonical scenario order and assertions; compare first failures with Known issues in the README. Run the build and e2e on both Windows and Linux. The runner validates the structure before it starts nodes, and each run uses its own Location servers, Redis key prefix, Compose project, and OS-assigned ports; keep that isolation when changing the runner.

## Project layout and extension points

### Accounts

`server/accounts/src/main/kotlin/MyGame/accounts/Program.kt` publishes the world list (`WorldInfo`: world ID, name, and Session endpoint from its `worlds` setting) at `GET` `Names.WORLD_LIST_PATH` with the JDK `HttpServer`, and accepts only the `shutdown` control command. It does not join a RouteMesh. Player IDs come from this example client, so a production Session must authenticate them.

### Session node

`GameSession` answers `SessionInfoRequest` from the binding, finds or creates the Player Actor and binds it when it receives `EnterWorldRequest`, relays only packets in its client allowlist, and sends `ActionRejected(packet-not-allowed, 0)` for other packets. Add authentication before binding and retain the typed packet relay so Framework can identify the connection for replies to that player. Each Session node serves one world: `config.worldId` selects the mesh (`Names.mesh`) in which it creates the Player Actor.

### Channels and players

An Actor is a game state object addressed by ID; `Player` in `server/channel/src/main/kotlin/MyGame/channel/infrastructure/zlink/Player.kt` owns the `GoldBalance` domain object, which decides gold and earn timing. `PlayerFactory` loads gold when the Actor is created, and accepted gold is saved before the domain state changes. A Spot is a state object that accepts Actors; `Zone` in `server/channel/src/main/kotlin/MyGame/channel/infrastructure/zlink/Zone.kt` identifies one field channel (`field@<n>`) and owns connected player IDs, and `Entry` in the same file receives new Actors.

`server/channel/src/main/kotlin/MyGame/channel/Program.kt` registers the handlers, the Entry Spot, the `Zone` factory (`stableTypeLimit(config.zoneCapacity)`, `SPOT_WIDE`), and the `Player` factory in the mesh of the node's world. `Actions` and `EntryActions` in `server/channel/src/main/kotlin/MyGame/channel/infrastructure/zlink/Handlers.kt` connect player requests to the Zone and Entry. The gold rule (`GoldBalance`) is in `server/channel/src/main/kotlin/MyGame/channel/domain/GoldBalance.kt`, the persistence port (`PlayerRepository`) in `server/channel/src/main/kotlin/MyGame/channel/application/PlayerRepository.kt`, and its Redis adapter (`PlayerData`) in `server/channel/src/main/kotlin/MyGame/channel/infrastructure/redis/PlayerData.kt`. When changing node composition, update registrations, `server/config/`, and the descriptor together so the structure check validates the same composition.

### Shared contracts and hosting

`server/shared/src/main/kotlin/MyGame/Contracts.kt` defines names, `GameRules` contract limits and reward values, `Rejection` reason strings, `NodeConfig` (process settings), and messages shared by processes. `Hosting.kt` defines `configure` for hosting and diagnostics, and `runNode`, which starts a node and handles the stdin control commands; `Control.kt` defines the control and readiness strings. `Names` holds the world, mesh, and channel naming (`mesh`, `zone`, `channel`) and `Roles` the node roles; `Stores.kt` defines the Location Store; `Hosting.kt` also creates the fixed Zones listed in `zoneIds` and handles `create-update-zone`. Keep hosting and the control protocol here instead of duplicating them per role. Add contracts used by several processes in `Contracts.kt`.

### E2E client

`e2e/src/main/kotlin/MyGame/e2e/Client.kt` connects through the public stream connector, and `Scenarios.kt` checks results observable by the client. `Nodes.kt` manages the processes and the Compose project for each run, `Structure.kt` validates the composition, and `Program.kt` selects scenarios and sets the exit code (a failed scenario or a failed cleanup exits with 1). `DockerRuntime.kt` runs nodes as containers in Docker mode, and `Cleanup.kt` collects cleanup failures. Verify new gameplay through received client results. The project includes no separate unit-test module.

## ZLink concepts in this project

### RouteMesh and channels

A RouteMesh connects nodes that exchange messages between processes; this project runs one mesh per world (`Names.mesh`: `my-game-world-a` and `my-game-world-b`) with its own Location server and Redis. Channels distinguish messages by purpose and name; this project declares no application channels (`channels` is empty in `zlink.structure.json`). The channels of the game design (`field@1`, `field@2`) are Zone Spots, not messaging channels. [Channel messaging](https://docs.zlink.systems/kotlin/guide/server/20-channel-messaging/) describes registration and calls.

### Spots and Actors

`Entry` handles Actor entry and `Zone` represents one field channel; the fixed Zones are created at node startup from `zoneIds`. The [Spot guide](https://docs.zlink.systems/kotlin/guide/server/21-spot/) describes registration and calls for these objects. `Player` is addressed by player ID and keeps its gold when its host Zone changes; the [Actor guide](https://docs.zlink.systems/kotlin/guide/server/22-actor/) describes Actor creation and calls.

### STREAM and Sessions

With [STREAM](https://docs.zlink.systems/kotlin/guide/server/23-stream/), which processes packets on client connections, `GameSession` obtains the Player Actor, binds it, and relays the original typed packet. Actor handlers send messages to the client through the bound Session. [Session and Actor](https://docs.zlink.systems/kotlin/guide/server/24-actor-session/) describes the relationship between connections and Actors.

### Location Store

The Location Store records an object's current runtime location by ID; this project uses the ZLink Location server through `ZLinkEtcdLocationStore` in `Stores.kt`, one server per world, and `docker-compose.yml` names the server image. One server holds one namespace, so every e2e deployment starts its own servers. Application code addresses Actors and Spots by ID rather than node address, so calls can use the same ID after placement changes. The [Location guide](https://docs.zlink.systems/kotlin/guide/server/25-location/) explains location resolution.

### Actor membership

A membership change moves an Actor from one Spot to another. Admission is the target Spot's decision to accept or reject the membership request. `EntryActions.enter` requests deferred admission to `field@1`, and `Actions.change` requests deferred admission to the Zone of the requested channel with `joinSpot(...).defer()`. `Zone.onActorJoinSuspending` accepts when the player ID matches, and `Player.onJoinCompletedSuspending` requires an accepted result. [Actor membership](https://docs.zlink.systems/kotlin/guide/server/35-actor-membership/) explains the order of admission and completion.

### Host relocation and drain

`PlayerTransfer` stores gold and remaining cooldown milliseconds; `ZoneTransfer` stores connected player IDs. The [Relocation guide](https://docs.zlink.systems/kotlin/guide/server/37-relocation/) explains the procedure.

## Request flow

Requests in the example game follow this path. Reading the code along this path before adding or transferring a feature locates the places to change.

1. The client asks Accounts for the world list with `GET` `Names.WORLD_LIST_PATH`, chooses a world, and connects to its Session endpoint over STREAM. The first packet is `EnterWorldRequest`.
2. `GameSession` calls `getOrCreate` for the Player Actor by `playerId` in the mesh of its world, binds it to the Session with `bindOrGet`, and relays the original packet. `PlayerFactory` loads the player's gold from the world's Redis when the Actor is created.
3. A new Actor starts in the Entry Spot `Entry`. `EntryActions.enter` checks the identity and requests `joinSpot(field@1)` with `defer()`. `Zone.onJoinedActorSuspending` sends `PlayerView` (world, channel, node, gold), and `Actions.forward` passes it through the bound Session.
4. `ChangeChannelRequest` reaches `Actions.change`, which requests `joinSpot` to the Zone of the new channel. The client connection and `SessionInfo` do not change, even when that Zone is on another node.
5. `EarnRequest` reaches `Actions.earn`. `GoldBalance` rejects an early or over-limit earn without changing state; accepted gold is saved before the Actor changes. `ViewRequest` and `Zone.show` return the current `PlayerView`.
6. A reconnecting client sends `EnterWorldRequest` on a new Session. The same Actor is bound, and `Actions.enter` resends the view after checking the identity.
7. To replace a play node (channel), `runNode` in `Hosting.kt` requests relocation. Framework transfers the gold snapshot from `PlayerTransfer` and connected player IDs from `ZoneTransfer` to another node.

## Extend this template's domain

1. When creating a typed message, declare nullability and wire types in the shared contract.
   - Use a nullable Kotlin type such as `String?` in a DTO. A Java record used from Kotlin declares nullability with `@Nullable`. To allow omission in a Kotlin DTO, declare a primary-constructor default.
   - Encode 64-bit integers as decimal strings in JSON. Browser clients also send strings, for example `"handNumber": "42"`. [Message value rules](https://docs.zlink.systems/kotlin/guide/server/20-channel-messaging/#12-message-value-rules)

Extend this template's domain to build an MMO world-and-channel server. Keep one owner for each game decision.

1. Put player gold and earn timing in `server/channel/src/main/kotlin/MyGame/channel/domain/GoldBalance.kt`. Put connected player IDs and channel membership views in `server/channel/src/main/kotlin/MyGame/channel/infrastructure/zlink/Zone.kt`.
2. Add typed messages in `server/shared/src/main/kotlin/MyGame/Contracts.kt`. Add every client-sendable packet name to the allowlist in `server/session/src/main/kotlin/MyGame/session/Program.kt`.
3. Add observable assertions to `e2e/src/main/kotlin/MyGame/e2e/Scenarios.kt`. Add each scenario ID to `Contracts.kt` and its execution order to `zlink.structure.json` (`run.scenarios` and `run.commands`). Preserve existing scenario coverage.

## Development considerations

### State and message contracts

Use the public packages from Maven Central at the versions pinned in `build.gradle.kts`, and keep project dependencies between this project's own Gradle modules. Process typed messages with the default Framework JSON serializer so processes use the same contract. Limit direct serialization in relocation adapters (the `*Transfer` classes) to application state, keeping management of Framework execution state separate from game state. Framework owns routing, leases, membership, completion, queues, and execution gates; do not duplicate those decisions in application state.

`GoldBalance` owns gold and earn timing; `Zone` owns connected player IDs. `PlayerTransfer` captures gold and cooldown remaining milliseconds, and `ZoneTransfer` captures the player ID list. Replies inside an Actor handler go through that Actor's bound Session; other pushes address the Actor by player ID with the public Actor client, and the receiving Actor handler forwards them through its bound Session. A Spot must not retain Actor references for later delivery because host relocation does not repeat `onJoinedActor` on the target. Session binding owns Actor identity, so game messages do not duplicate it (`SessionInfo` reads the current binding). Sessions forward only allowlisted client packets; the Actor or Spot responsible for the state makes gameplay decisions.

### Asynchronous execution and lifecycle

Await public calls with `await()` as the template does, and avoid blocking calls such as `.join()`, `.get()`, `runBlocking`, or `Thread.sleep` in handlers and callbacks. `Zone` is registered with `SPOT_WIDE`, which gives Spot handlers, member Actor handlers, and lifecycle callbacks of the same Zone a shared execution gate. Do not protect the same state again with another lock or queue. Awaiting can retain the turn, so do not await work that requires that turn to finish, such as a request back to the same Spot; perform long-running work outside handlers. The [Execution model](https://docs.zlink.systems/kotlin/guide/server/32-execution-model/) explains these execution boundaries.

Keep type registration and per-instance callbacks in their defined lifecycle phases. The fixed `Zone` Spots are created at node startup with `getOrCreate`; [Activation and lifetime](https://docs.zlink.systems/kotlin/guide/server/34-activation-lifetime/) explains creation and initialization. Use `joinSpot(...).defer()` and the public completion callback (`onJoinCompletedSuspending`) for membership changes, and relocation with runtime observations (`drain`, then `SAFE_TO_SHUTDOWN`) for host shutdown, so request acceptance is not mistaken for completion. `Control.kt` derives the safe-shutdown wait (`SAFE_DEADLINE`) from the Message Follow duration (`MESSAGE_FOLLOW`) and the host deadline (`HOST_DEADLINE`); change them there only.

### Reconnection and failure handling

Reconnect with the same player ID and bind the new Session to the same Actor to continue using existing player state. Framework manages current placement, so do not add an application route cache or reset player state during reconnect. Backpressure is the behavior that delays or rejects calls when processing capacity is unavailable; observe the public results described in the [Backpressure guide](https://docs.zlink.systems/kotlin/guide/server/33-backpressure/).

Investigate Framework failures using actual replies, events, and lifecycle results. Internal APIs, reflection, raw frames, private codecs, extra pollers, fixed sleeps, transport retries, increased deadlines, and weakened assertions do not verify the failing public operation and must not be added as fixes. Write code comments in English and exclude execution and build artifacts in `.logs/`, `build/`, `.gradle/`, and `.kotlin/` from commits. The project includes no formatter configuration; format Kotlin sources with ktfmt `--kotlinlang-style` from this directory only.

## Debugging

### Logs for each run

Preserve the first failing run and read its logs before deciding whether to run it again. An intermittent failure is an observed defect; a subsequent pass does not invalidate it. The runner prints `Logs: <path>` at start. `.logs/run-<id>/` contains the effective settings that `Nodes.kt` writes at node startup (`accounts.json`, `sessionA.json`, `sessionB.json`, `channelA1.json`, `channelA2.json`, `channelB.json`) and one directory per node start, `<node>-<uuid>/`, with `<node>-stdout.log` (readiness and control lines) and `<node>-stderr.log` (Framework logs and message flow). A replaced node reuses its settings file and starts a new directory.

In local mode, `compose.log` records the Compose commands, and the local build output is `.logs/build.log`. In Docker mode, the build, Redis, and outer cleanup logs are in `.logs/docker-<project>/` (`build.log`, `redis-start.log`, `redis.log`, `cleanup.log`). `redis.log` collects the logs of both world Redis services (`dbA` and `dbB`). `location-<world>.log` next to the node logs holds the log of each Location server.

### Diagnostic levels

`configure` in `server/shared/src/main/kotlin/MyGame/Hosting.kt` enables message flow, which records the stages from message receipt to completion, with this setting.

```kotlin
options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL)
```

`NORMAL` records receive, dispatch, and completion stages and errors; `ERRORS` limits the records to errors, and `OFF` disables them. Use `DETAILED` for timing detail, and also call `includeMessageSizes(true)` on the same dispatch options for size recording. Detailed recording adds cost, so use it for the required investigation scope.

`NodeConfig` defines no diagnostics JSON key, so change the `configure` call, rebuild, and restart to apply startup settings. `ZLinkFrameworkRuntime.setMessageFlowModeAsync` changes the mode at runtime, but this project's stdin controls do not call it. [Monitoring](https://docs.zlink.systems/kotlin/guide/server/26-monitoring/) and [Observability diagnostics](https://docs.zlink.systems/kotlin/reference/08-observability-diagnostics/) describe diagnostic records and settings.

### Message flow investigation

The runner saves Framework message flow to each node’s `*-message-flow.log` and other diagnostics to `*-stderr.log`. A record's `flow` value identifies a message across nodes, and `corr` relates request and reply records. Flow records contain `zlink flow:`; failures have `outcome=failed`, `error_type`, and `error_message`.

Read the failure fields and preceding stage together without filtering categories out. Flow IDs differ between runs, so compare passing and failing runs by logical operation, Actor ID, and stage order to find the first missing or failed stage. If startup fails before message flow recording, preserve the startup exception and stack.

### Supplementary tracing and cleanup

For supplementary STREAM connector tracing in the e2e runner, set the environment variable in the parent process before a `--local` run. The Docker runner and nodes do not inherit host variables; add diagnostic environment values explicitly to the Compose service or node creation when required. In PowerShell, use this environment variable.

```powershell
$env:ZLINK_JAVA_STREAM_TRACE = "1"
```

The value applies to child processes started from that environment. In Bash, set the same variable as follows.

```bash
export ZLINK_JAVA_STREAM_TRACE=1
```

`ZLINK_JAVA_STREAM_TRACE` is a version-specific diagnostic switch in the public `0.34.2` package, so do not use it as a routing API. Let the runner clean up its own processes and Compose project, keep its Docker socket control path, preserve cleanup failures, and avoid stopping unrelated processes or containers.

## Reporting ZLink defects

### Identifying a defect

A ZLink defect is a case where a public API called as documented produces a result that differs from the documentation. First compare your API usage with the public guides and samples linked above to rule out an application usage error. If the usage is correct, report an issue instead of adding a workaround, and keep the scenario assertions unchanged. A workaround hides the defect and stays in the code after you upgrade to a fixed package, where it changes behavior.

### Checking existing issues

Before filing, search both open and closed [ZLink issues](https://github.com/zlinksystems/zlink/issues?q=is%3Aissue) by error message, exception type, and API name. If the same defect is already reported, add your environment and logs to that issue instead of opening a new one. If it matches a closed issue, find the package version that contains the fix in that issue, raise `frameworkVersion` in `build.gradle.kts`, and run again.

### Issue body

The body follows the issue template of the ZLink repository. Copy the following form and fill it in.

```markdown
# Issue description
<scenario and the public operation that fails>

# Environment
* zlink version: <frameworkVersion and bindingVersion from build.gradle.kts>
* OS: <OS, JDK version>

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

Put the language and the failing behavior in the title (for example, `framework(kotlin): Spot startup fails with empty SpotId`). Record the filed issue number in the README Known issues so the project keeps the place to re-verify when a fixed package is released.

## Client connection

[README: Client connection](README.md#client-connection) owns the endpoint, initial flow, installation choices, and Kotlin example. Keep it aligned with this template's config, startup READY output, DTOs, and e2e client. Use the `frameworkVersion` pin in `build.gradle.kts` for connector dependencies; do not hard-code a release in documentation. Register push handlers before sending, preserve cleanup, and distinguish pushes from correlated replies. Preserve the initial admission packet and validate identity before Actor binding in production.
