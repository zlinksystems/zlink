# MyGame development guide

## Rules for AI

Every server process in this project is a stateful ZLink node. Before writing code, decide which kind you are editing.

- A game node is not a REST server. A player's state is owned by one session-bound Actor (or the Spot that owns a shared value). Load it once on connect; do not read the database while handling a request.
- Write only results to the database, one transaction per round. Check duplicate gameplay requests in Actor or Spot memory. The API node owns durable deduplication of round commits by table ID and hand number.
- While a game is running, a Spot handler never awaits a remote request or a database reply: the await holds the Spot's turn and stops every message and timer in it. When a round ends, the Spot writes the results of all its Actors in one transaction, then tells each Actor after the commit.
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

Details: [Stateful game nodes and the HTTP lobby](https://docs.zlink.systems/node/guide/server/03-concepts/#10-stateful-game-nodes-and-the-http-lobby)

## Project overview

This Node.js 22 (TypeScript, NestJS) project is a board-table game server example in which players queue for a match or join a table by ID, play hands, and reconnect to the same seat. It runs a Session gateway, a Matchmaker node that hosts the Pool Instance Spot, Table nodes A and B that host Table Spots and Player Actors, a Location server for object locations, and an API node that stores player records in Redis. `package.json` pins the ZLink Framework and connector packages to `0.34.0`.

The project layout and feature procedure below describe where to add gameplay. The [README](README.md) covers prerequisites, local execution, and deployment. [zlink.structure.json](zlink.structure.json) describes the initial node composition and scenarios; Framework and the Location server manage object placement at runtime.

> **Documentation and package versions.** The [ZLink documentation](https://docs.zlink.systems/), [Node.js guide](https://docs.zlink.systems/node/guide/server/), [API reference](https://docs.zlink.systems/node/reference/), and [agent index](https://docs.zlink.systems/llms.txt) are the public documentation entry points. When a current guide describes a newer release, check its API against the package pinned in `package.json`.

## Client connection

Use the [README client connection section](README.md#client-connection) for the client installation table and minimal TypeScript example. The Session `players` STREAM listener defaults to `ws://127.0.0.1:0` in `server/config/session.json` (WebSocket root path `/`, OS-assigned port); use the actual endpoint from the Session's `READY` output. Table mesh listeners and Redis are not game client endpoints. Loopback and the Docker runner's shared network namespace limit default reachability; an external client needs a running deployment with a reachable listener and exposed port. HTTPS browser pages need `wss://`, which is not configured by default.

Follow `e2e/client.mts`: connect, register listeners, and submit `JoinTableRequest(playerId, tableId)` for direct seating or `FindMatch(playerId)` for matchmaking. Both paths receive `TableView` as a push. The matchmaking path also receives `MatchQueued` and `MatchFound`. After joining, `SessionInfoRequest` returns `SessionInfo` through `request(...).submit()`. Use this template's DTOs and packet names, retain the default JSON codec, and validate identity before binding when adding authentication. Check public connector source and the package pinned in `package.json` before changing the example.

## Development commands

Run one scenario with `./run-e2e.sh --scenario reconnect`. Close the connection only after receiving the reply to the last request. The server may miss a send that is immediately followed by close.

From this directory, run `./run-server.sh` on Linux or WSL, or `.\run-server.cmd` on Windows. It builds with Node.js 22 and npm, starts Redis in Docker and keeps the Node.js server processes running in the foreground. Wait for the printed Session WebSocket URL before connecting a client. Ctrl+C shuts down the server.

Run `./run-e2e.sh` or `.\run-e2e.cmd` from a second terminal. If `.logs/server.json` identifies a live server, the runner attaches and runs the scenarios that preserve the deployment. Stop that server to run the default isolated Docker suite, including the `update` and `persist` scenarios. Use `--attach` or `-Attach` to require an active server. Docker builds and isolated Docker runs work without a host Node.js installation.

```powershell
pwsh -NoProfile -File ./run-e2e.ps1 -BuildOnly
pwsh -NoProfile -File ./run-e2e.ps1
pwsh -NoProfile -File ./run-e2e.ps1 -Scenario table,reconnect
pwsh -NoProfile -File ./run-e2e.ps1 -CheckStructure
```

Bash provides the same workflow:

```bash
./run-e2e.sh --build-only
./run-e2e.sh
./run-e2e.sh --scenario table,reconnect
./run-e2e.sh --check-structure
```

For host process debugging, install Node.js 22 or later and npm, then add `--local` or `-Local`; the nodes run as local processes with Redis in Docker. Add `--no-build` or `-NoBuild` only with an existing local build. Keep canonical scenario order and assertions; read the first failure and the associated node and client logs.

## Project layout and extension points

### Session gateway

`server/session/main.ts` registers STREAM and the mesh listener, and `server/session/session.ts` handles connection callbacks and forwards incoming packets. A Session is a communication object for a connection; Framework provides binding to associate it with a player state object. `Session` accepts `JoinTableRequest` or `FindMatch` as the first packet. Add authentication before binding and retain the existing typed packet relay so Framework can identify the connection for replies to that player.

### Matchmaker

`server/matchmaker/main.ts` registers the Pool Instance Spot factory. Play nodes address `pool-board` with `.instanceSpot(Names.pool)`, and the first request activates it. The Pool reserves the oldest waiting pair. The Pool records the pair as preparing and sends `PrepareRoom` to the Play nodes’ `room-provisioner-board` Instance Spot. That Spot creates the Table User Spot and forwards `PrepareRoom` to it. The Table sends `RoomPrepared` to the Pool, which handles it in a new turn. The Pool releases the tickets on failure or moves the assignment to awaiting entry and sends `MatchAssigned` on success. The Pool commits after both admission reports and decides when to withdraw an assignment or cancel a waiting ticket. A reserved ticket is subject to the 10-second entry deadline. A waiting ticket expires after 120 seconds or after 15 seconds disconnected. The Table checks the assigned members and owns game state. Player Actors retain their matchmaking state across moves.

MatchRule in `server/matchmaker/domain/` owns pair selection. Extend it to consider ratings, and apply a competitive acceptance step in the Pool before commitment.

### API node and player records

The API node serves the ClientServer Channel. A Player Actor loads chips once before its first seating, through `loadPlayer`. After settlement the Table calls `commitRound` once with every seat's chips and publishes the results after the API acknowledges the Redis transaction. Redis stores records under the deployment prefix followed by `players:`.

### Tables and players

A Spot is a state object that accepts Actors and executes shared game rules; `Table` in `server/table/infrastructure/table.ts` admits players, builds the table view, and publishes it to every seat. The game rules and the application snapshot live in `TableState` in `server/table/domain/table-state.ts`: seats, chips, deck, hands, turn, hand number, pot, and settlement. Change game rules there, and keep Framework callbacks and I/O in `server/table/infrastructure/`. The `Player` Actor retains its matchmaking state and reports the result of joining its assigned table.

`server/table/main.ts` registers the Entry Spot, factories, and handlers, and every new handler is added to its `providers` array. Add handlers that combine player rules with table rules in `server/table/infrastructure/handlers.ts`. When changing node composition, update registrations, `server/config/`, and the descriptor together so the structure check validates the same composition. The optional `tableCapacity` setting in a node's configuration sets the public stable-type limit for Tables on that node; omitted or zero leaves capacity unlimited, and the e2e runner sets it so that a replacement node must host the new table.

### Shared contracts and hosting

`server/shared/messages.ts` defines messages shared by processes, `server/shared/constants.ts` defines names, scenario IDs, limits, and control strings, and `server/shared/config.ts` defines process settings. `server/shared/hosting.ts` configures hosting and diagnostics and handles runtime control commands, while `server/shared/diagnostics.ts` writes diagnostic records to stderr. Define messages in `server/shared/messages.ts`: the build generates packet schemas from that directory. Table state stays in `TableState`, so separate processes do not independently modify the same fact.

### E2E client

`e2e/client.mts` connects through the public connector and runs the scenarios, which check results observable by the client. `e2e/domain.test.ts` unit-tests `TableState` and runs after the build with `node --test dist/e2e/domain.test.js`; `npm run typecheck`, `npm run lint`, and `npm run format:check` check types, lint rules, and formatting. `e2e/runner.ts` starts nodes, captures logs, and cleans up what each run created, while `e2e/structure.ts` validates composition. Verify new gameplay through received client results.

## ZLink concepts in this project

### RouteMesh and channels

A RouteMesh connects nodes that exchange messages between processes; this project uses `Names.mesh` (`my-game-tables`). [Channel messaging](https://docs.zlink.systems/node/guide/server/20-channel-messaging/) describes registration and calls.

### Spots and Actors

`Entry` handles the first admission of an Actor, and `Table` represents one table. `Table` is a User Spot created on demand by its table ID. The Table keeps seats while Actors move or reconnect. The [Spot guide](https://docs.zlink.systems/node/guide/server/21-spot/) describes registration and calls for these objects, and the [Actor guide](https://docs.zlink.systems/node/guide/server/22-actor/) describes Actor creation and calls.

### STREAM and Sessions

With [STREAM](https://docs.zlink.systems/node/guide/server/23-stream/), which processes packets on client connections, `Session` obtains the Player Actor from `JoinTableRequest`, binds it, and forwards the original typed packet. Actor handlers send messages to the client through the bound Session. [Session and Actor](https://docs.zlink.systems/node/guide/server/24-actor-session/) describes the relationship between connections and Actors.

### Location Store

The Location Store records an object's current runtime location by ID; this project uses the Location server (`@zlink-systems/framework-locations-etcd`). Application code addresses Actors and Spots by ID rather than node address, so calls can use the same ID after placement changes. The [Location guide](https://docs.zlink.systems/node/guide/server/25-location/) explains location resolution.

### Actor membership

A membership change moves an Actor from one Spot to another. Admission is the target Spot's decision to accept or reject the membership request. `EntryJoin` requests deferred admission to the table with `joinSpot(...).defer()`, `Table.onActorJoin` accepts or rejects the seat, and `Player.onJoinCompleted` observes the completion result. [Actor membership](https://docs.zlink.systems/node/guide/server/35-actor-membership/) explains the order of admission and completion.

### Host relocation and drain

Relocation changes an object's execution host; drain moves a host's workload elsewhere so the host can shut down. Application adapters capture and restore game state (`TableState.snapshot`, restored by `TableRelocation`), while Framework transfers workload and routes. `runHost` in `server/shared/hosting.ts` requests public host relocation on the `drain` command and observes safe shutdown; the [Relocation guide](https://docs.zlink.systems/node/guide/server/37-relocation/) explains the procedure.

## Request flow

Requests in the example game follow this path. Reading the code along this path before adding or transferring a feature locates the places to change.

1. The client connects to the Session node over STREAM and sends the first packet, `JoinTableRequest`. `Session` checks the first packet name, calls `getOrCreate` for the Player Actor by `playerId`, binds it to the Session, and relays the original packet.
2. A new Actor starts in the Entry Spot `Entry`. The `EntryJoin` handler checks the identity. For first entry, it calls `getOrCreate` for the Table by `tableId`, and requests `joinSpot(...).defer()`. Entry rejects a reconnect with `not-seated`.
3. `Table.onActorJoin` seats the player through `TableState.admit`. When the table is full, `Player.onJoinCompleted` sends `ActionRejected` through the bound Session. After admission, `Table.onJoinedActor` publishes `TableView` to every seat by player ID, and the `Deliver` handler forwards it through each bound Session.
4. `Start` and `Bet` call `TableState.start` and `TableState.bet`. A valid action publishes `TableView`, `HandDealt`, or `HandResult` to the seats. For settlement, the Table commits the round through the API before publishing `TableView` and `HandResult`. An invalid action sends `ActionRejected` to the requester through its bound Session.
5. After a reconnect, the new Session sends `JoinTableRequest` again. The `Rejoin` handler sends the table view and the player's cards directly through the bound Session.
6. To replace a node, the `drain` command in `runHost` requests relocation. Framework takes the game state from `capture` in `TableRelocation` and calls `restore` on another node.

## Extend this template's domain

Extend this template's domain to build a board-game server. `TableState` in `server/table/domain/table-state.ts` owns the table state and game-rule decisions.

### Add a rule

1. Add typed request and result classes to `server/shared/messages.ts`. Keep packet names and rejection reasons in `server/shared/constants.ts`; `messages.ts` owns the shared integer limit.
   - Declare nullable fields as `T | null`. The template schema generator emits `{ type: "nullable", value }` for the packet. Use `?` separately to allow omission.
   - Encode 64-bit integers as decimal strings in JSON. Browser clients also send strings, for example `"handNumber": "42"`. [Message value rules](https://docs.zlink.systems/node/guide/server/20-channel-messaging/#12-message-value-rules)
2. Add state and decisions to `TableState`. Keep Framework callbacks and I/O in `server/table/infrastructure/`, and preserve the application snapshot through `TableRelocation`. For a time-based rule, make `TableState` the only decision owner, use a monotonic clock, accept a test clock only through its constructor, and store remaining milliseconds in the snapshot.
3. Add only client-to-server requests to the allowlist in `server/session/session.ts`. Reject other packets with `packet-not-allowed`.
4. Add client-visible checks to `e2e/client.mts` and domain-boundary tests to `e2e/domain.test.ts`. Keep the existing scenarios and align their order with the README table and `run.scenarios` in `zlink.structure.json`.

The server validates requests and calculates results. Reject values above `9,007,199,254,740,991` and any result that exceeds this limit before changing state. Rejected actions leave values, sequences, and cooldowns unchanged. `ActionRejected` carries `reason` and `retryAfterMs`; the latter is zero unless the server rejects an action for a time limit. A client waits only for a positive delay supplied by the server. Do not add fixed waits or longer deadlines to pass a scenario.

## Development considerations

### State and message contracts

Use public npm packages at the versions pinned in `package.json`, and keep imports between this project's own modules relative. Process typed messages with the default Framework JSON serializer so processes use the same contract; the build generates the packet schemas and `server/shared/hosting.ts` loads them. Limit direct serialization in relocation adapters to application snapshots, keeping management of Framework execution state separate from game state.

Manage each game fact, such as a seat's chips, in the object responsible for changing it; here that is the Table. Store player IDs in the Table rather than Actor references, because host relocation does not repeat `onJoinedActor` on the target. Reply to the requesting Actor through the handler's bound Session, and push to the other seats by addressing the Actor by player ID. `SessionInfo` is the source of Actor identity. The playerId in `JoinTableRequest` is an e2e input; validate the identity in `Session` when you add authentication. Node.js typed handlers currently receive the fields without the declared class (#1731), so `Deliver` restores the class from a packet-name table before forwarding; keep that table in step with the pushes you add. Keep the Message Follow duration and the derived `Limits.safeMs` observation deadline in `server/shared/constants.ts`.

### Asynchronous execution and lifecycle

Await public asynchronous calls as the template does, and do not block handler execution with synchronous I/O or busy loops. Since `SpotWide` limits execution over the same state, do not protect that state again with another lock or queue. Awaiting can retain the turn, so do not await work that requires that turn to finish, such as a request back to the same Spot; perform long-running work outside handlers. The [Execution model](https://docs.zlink.systems/node/guide/server/32-execution-model/) explains these execution boundaries.

Keep type registration and per-instance callbacks in their defined lifecycle phases. Apply the User Spot contract to `Table`, which is created on demand by its ID; [Activation and lifetime](https://docs.zlink.systems/node/guide/server/34-activation-lifetime/) explains creation and initialization. Use `joinSpot(...).defer()` and the public completion callback to take a seat, and relocation with runtime observations for host shutdown, so request acceptance is not mistaken for completion.

### Reconnection and failure handling

Set `reconnect: true` in `JoinTableRequest` when resuming a previously assigned seat. The Actor’s existing Table membership handles the request. Entry responds with `ActionRejected` (`not-seated`) when membership is missing. Discard the previous table ID and return to matchmaking with `FindMatch` on the bound Session. Omit `reconnect` or send `false` for first entry.

Reconnect with the same Actor ID and bind the new Session to continue using the existing seat. Framework manages current placement, so do not add an application route cache or reset the table during reconnect. Backpressure is the behavior that delays or rejects calls when processing capacity is unavailable; observe the public results described in the [Backpressure guide](https://docs.zlink.systems/node/guide/server/33-backpressure/).

Investigate Framework failures using actual replies, events, and lifecycle results. Internal APIs, reflection, raw frames, private codecs, extra pollers, fixed sleeps, transport retries, increased deadlines, and weakened assertions do not verify the failing public operation and must not be added as fixes. Write code comments in English and exclude execution and build artifacts in `.logs/`, `dist/`, and `node_modules/` from commits.

## Debugging

### Logs for each run

Preserve the first failing run and read its logs before deciding whether to run it again. An intermittent failure is an observed defect; a subsequent pass does not invalidate it. `.logs/run-<id>/` contains effective settings written by `e2e/runner.ts` at node startup and logs for each node.

Settings files are `session.json`, `tableA.json`, `tableB.json`, and `matchmaker.json`. `NodeProcess` in `e2e/runner.ts` records diagnostic stderr in `<node>-<n>.err.log` and readiness/control stdout in `<node>-<n>.out.log`, where `<n>` counts the processes started in the run; a replaced node has a second pair with a later `<n>`. The runner also captures each node's message-flow diagnostics in `<node>-<n>.flow.log`. The client packets each scenario received are in `<scenario>-<suffix>.jsonl`. Docker command logs of the run are `docker-<label>.log`, and local build output is in `.logs/build.log`. The shell runner writes Docker build, Redis, and outer cleanup logs to `.logs/docker-<project>/`. The `.out.log` file also contains `ZLINK_E2E_DIAG` JSON lines with ISO UTC timestamps for process spawn, READY wait start, READY receipt, and READY timeout; timeout records include the last received line and its timestamp.

### Diagnostic levels

`runHost` in `server/shared/hosting.ts` enables message flow, which records the stages from message receipt to completion, with this setting.

```typescript
builder.configureDispatch().messageFlow('normal');
```

`normal` records receive, dispatch, and completion stages and errors. The accepted modes are `off`, `errors`, `normal`, and `detailed`; use `detailed` only for the investigation scope that needs it, because it records more.

`server/shared/config.ts` defines no diagnostics key, so change the hosting call, rebuild, and restart to apply startup settings. This project's stdin controls do not change the mode at runtime. [Monitoring](https://docs.zlink.systems/node/guide/server/26-monitoring/) and [Observability diagnostics](https://docs.zlink.systems/node/reference/08-observability-diagnostics/) describe diagnostic records and settings.

### Message flow investigation

`server/shared/diagnostics.ts` writes diagnostic records to stderr as JSON lines and prefixes message-flow lines with `ZLINK_MESSAGE_FLOW`. The runner copies their JSON into the node's `.flow.log` file. A record's `flow` value identifies a message across nodes, and `corr` relates request and reply records. The `body` field starts with `zlink flow:`; failures have `outcome=failed`, `error_type`, and `error_message`.

Read the failure fields and preceding stage together without filtering categories out. Flow IDs differ between runs, so compare passing and failing runs by logical operation, Actor ID, and stage order to find the first missing or failed stage. If startup fails before message flow recording, preserve the startup exception and stack.

### Supplementary tracing and cleanup

In local process mode, set supplementary relocation tracing in the parent environment before starting nodes. Docker nodes do not inherit host environment variables. In PowerShell, use this environment variable.

```powershell
$env:ZLINK_DEBUG_FRAMEWORK_RELOCATION = "1"
```

The value applies to child processes started from that environment; preserve stderr alongside message flow. In Bash, set the same variable as follows.

```bash
export ZLINK_DEBUG_FRAMEWORK_RELOCATION=1
```

`ZLINK_DEBUG_FRAMEWORK_RELOCATION` is a version-specific diagnostic switch in the public `0.34.0` package, so do not use it as a routing API. Let the runner clean up its own processes and Compose project, preserve cleanup failures, and avoid stopping unrelated processes or containers.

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

- zlink version: <package versions from package.json>
- OS: <OS, Node.js version>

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

Put the language and the failing behavior in the title (for example, `framework(node): Spot startup fails with empty SpotId`). Record the filed issue number in the README Known issues so the project keeps the place to re-verify when a fixed package is released.
