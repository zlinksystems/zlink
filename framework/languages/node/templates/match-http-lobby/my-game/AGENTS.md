# MyGame development guide

## Rules for AI

### Use this template as a reference

This template is a reference. To build a new game, create a new project and design its nodes, Spots, Actors and messages for that game, using this template's structure and rules as reference; do not rename or edit this template in place into the game.

### Server design

`server/lobby` is an API node that holds no game state; the session node manages client connections, and the play nodes host the game Spots. Before writing code, decide which kind you are editing.

- A play node hosts Spots. A session-bound Actor owns the player's state, and a Spot owns shared state. Load it once on connect; do not read the database while handling a request.
- Write only results to the database, one transaction per round. Check duplicate requests in Actor or Spot memory.
- While a game is running, a Spot handler never awaits a remote request or a database reply: the await holds the Spot's turn and stops every message and timer in it. When a round ends, the Spot writes the results of all its Actors in one transaction, then tells each Actor after the commit.
- Values many players see live in node memory or one owning Spot; values many requests update are applied by that one owning Spot. A process that does not own a value sends a request to its owner instead of writing it.
- Spots and Actors already process one message at a time. Do not guard their state with locks, semaphores or process-wide static stores, and do not update memory from database commit hooks; the writer updates its owner's memory after commit, others send a message to the owner.
- Split roles so the game can scale out from day one: play nodes host lobby and room Spots and player Actors and are the only processes you add; a dedicated play node hosts only game-wide Instance Spots (matchmaking, game-wide values), and the API node and room hosts omit those factories. Send and request by Spot ID only; placement is configuration. Keep shared-Spot values recoverable from room resends or a database read at startup.
- Never have two Actors or Spots wait on requests to each other inside a turn; notify with send and let the state owner decide.
- Actors move between nodes when they join a Spot or relocate. Keep all mutable Actor fields in one state record, register stateful Actors with the state-preserving relocation policy, and test that save and restore preserve every field.
- Player data reaches a Spot with the Actor that joins it; do not request it per player at Spot entry. If a Spot truly needs extra data, fetch it for all players in one request before the game starts.
- Keep game rules as synchronous domain code with no ZLink or database calls. Reach the database only through capability ports named after game events (`loadPlayer`, `commitRound`), never a generic CRUD repository. Keep the domain model (rounds, hands, wallets) separate from message DTOs and database rows, converting once at the handler and adapter boundary. Do not add pass-through layers or a service layer outside Spots and Actors.
- Decide what remains in the database if the process dies now, and how startup cleans it up. Retry only on the "being removed" reply; return other failures to the caller.
- Do not block, sleep, retry or raise timeouts in handlers; ZLink waits for remote connections. Report ZLink defects with a minimal repro instead of compensating in game code.
- Send money or reward results only after the database commit.
- One decision has one owner; find the existing one before adding another. Take test expectations from the spec, not from the implementation.

The API node may read and write the database per request, but it holds no game state and changes game state only by sending requests to play nodes.

Details: [Responsibilities of Play and API Nodes](https://docs.zlink.systems/node/guide/server/03-concepts/#10-stateful-game-nodes-and-the-http-lobby)

## Project overview

This Node.js 22 (TypeScript, NestJS) project is an action/FPS server example with a matchmaking API node and server-authoritative duel rooms. A client requests a match over HTTP, receives a Room ID and a Session endpoint, and then connects over STREAM to move and shoot in the Room. It runs an API node, a Session node for connections, play nodes A and B (match) that host the Rooms, and the Location server for object locations. `package.json` pins the ZLink Framework and connector packages to `0.34.0`.

The project layout and feature procedure below describe where to add gameplay. The [README](README.md) covers prerequisites, deployment, and known issues in the public packages. [zlink.structure.json](zlink.structure.json) describes the initial node composition and scenarios; Framework and the Location server manage object placement at runtime.

> **Documentation and package versions.** The [ZLink documentation](https://docs.zlink.systems/), [Node.js guide](https://docs.zlink.systems/node/guide/server/), [API reference](https://docs.zlink.systems/node/reference/), and [agent index](https://docs.zlink.systems/llms.txt) are the public documentation entry points. When a current guide describes a newer release, check its API against the package pinned in `package.json`.

## Development commands

Run one scenario with `./run-e2e.sh --scenario lobby`. Close the connection only after receiving the reply to the last request. The server may miss a send that is immediately followed by close.

With the local server stopped, builds and e2e run the nodes and runner in Docker without a host Node.js installation. Run these commands from this directory.

```powershell
.\run-e2e.cmd -BuildOnly
.\run-e2e.cmd
.\run-e2e.cmd -Scenario lobby,hit,wall,input,reconnect,update
.\run-e2e.cmd -CheckStructure
.\run-e2e.cmd -CheckDomain
```

Bash provides the same workflow:

```bash
./run-e2e.sh --build-only
./run-e2e.sh
./run-e2e.sh --scenario lobby,hit,wall,input,reconnect,update
./run-e2e.sh --check-structure
./run-e2e.sh --check-domain
```

For host process debugging, install Node.js 22 or later and npm, then add `--local` or `-Local`; the nodes run as local processes with the Location server in Docker. Add `--no-build` or `-NoBuild` only with an existing local build. Keep canonical scenario order and assertions; compare first failures with Known issues in the README.

## Project layout and extension points

### API node

`server/lobby/main.ts` registers the API node as a mesh client that hosts no objects, and `LobbyHttp` in `server/lobby/http.ts` serves `POST /match` with `{playerId, mode}`. `Matchmaker` in `server/lobby/matchmaker.ts` holds the mode queues and pending participants, and creates each Room ID from the `room-` prefix and a hyphen-free UUID. The first request of a mode waits until a second player of the same mode arrives. The preparation callback in `LobbyHttp` creates the Room through `getOrCreate`, sends `PrepareRoom` with the matched members, and waits for `RoomPrepared` before returning the Room ID and the Session endpoint from the API node's configuration. The queue is not relocated.

### Session node

`server/session/main.ts` registers STREAM and the mesh listener, and `server/session/session.ts` handles connection callbacks and forwards allowed client packets. A Session is a communication object for a connection; Framework provides binding to associate it with a player state object. `Session` accepts `JoinRoomRequest` as the first packet and relays only `JoinRoomRequest`, `RoomViewRequest`, `MoveRequest`, `ShootRequest` and `SessionInfoRequest`. It rejects other packets with `ActionRejected("packet-not-allowed", 0)`. Add authentication before binding and retain the existing typed packet relay so Framework can identify the connection for replies to that player.

### Rooms and players

A Spot is a state object that accepts Actors and executes shared game rules. `RoomRoster` in `server/match/roster.ts` owns the prepared member list and admission decision; `RoomState` in `server/match/domain.ts` owns positions, HP, accepted sequences, phase, winner, and monotonic movement and fire timers. Change game rules in `domain.ts`, and keep Framework callbacks and I/O in `spots.ts` and `handlers.ts`. An Actor is a game state object addressed by ID; `Player` in `server/match/player.ts` holds no application state and reports a rejected admission.

`server/match/main.ts` registers the Entry Spot, factories, and handlers. Add handlers that combine player rules with Room rules in `server/match/handlers.ts`, and list every new handler in the `providers` array of `server/match/main.ts`. When changing node composition, update registrations, `server/config/`, and the descriptor together so the structure check validates the same composition. The `roomCapacity` setting limits the Room Spots per node.

### Shared contracts and hosting

`server/shared/messages.ts` defines messages shared by processes, `server/shared/constants.ts` defines names, scenario IDs, limits, and control strings, and `server/shared/config.ts` defines process settings. `server/shared/hosting.ts` configures hosting and diagnostics and handles runtime control commands, while `server/shared/diagnostics.ts` writes diagnostic records to stderr. Define messages in `server/shared/messages.ts`: the build generates packet schemas from that directory. Room state stays in `Room`, so separate processes do not independently modify the same fact.

### E2E client

`e2e/client.mts` connects through the public connector and runs the scenarios, which check results observable by the client. `e2e/runner.ts` starts nodes, captures logs, and cleans up what each run created, while `e2e/structure.ts` validates composition. Verify new gameplay through received client results; the project includes no separate unit-test project.

## ZLink concepts in this project

### RouteMesh and channels

A RouteMesh connects nodes that exchange messages between processes; this project uses `Names.mesh` (`my-game-arena`). [Channel messaging](https://docs.zlink.systems/node/guide/server/20-channel-messaging/) describes registration and calls.

### Spots and Actors

`Entry` handles the first admission of an Actor, and `Room` represents one dynamically created match. `Player` carries no game state of its own, so the Room keeps the facts while Actors reconnect. The [Spot guide](https://docs.zlink.systems/node/guide/server/21-spot/) describes registration and calls for these objects, and the [Actor guide](https://docs.zlink.systems/node/guide/server/22-actor/) describes Actor creation and calls.

### STREAM and Sessions

With [STREAM](https://docs.zlink.systems/node/guide/server/23-stream/), which processes packets on client connections, `Session` obtains the Player Actor from `JoinRoomRequest`, binds it, and forwards the original typed packet. Actor handlers send messages to the client through the bound Session. [Session and Actor](https://docs.zlink.systems/node/guide/server/24-actor-session/) describes the relationship between connections and Actors.

### Location Store

The Location Store records an object's current runtime location by ID; this project uses the Location server (`@zlink-systems/framework-locations-etcd`). Application code addresses Actors and Spots by ID rather than node address, so calls can use the same ID after placement changes. The [Location guide](https://docs.zlink.systems/node/guide/server/25-location/) explains location resolution.

### Actor membership

A membership change moves an Actor from one Spot to another. Admission is the target Spot's decision to accept or reject the membership request. `JoinRoom` requests deferred admission to the Room named in the request with `joinSpot(...).defer()`, `Room.onActorJoin` checks `RoomRoster.canAdmit` before `RoomState.admit`, and `Player.onJoinCompleted` observes a rejection. [Actor membership](https://docs.zlink.systems/node/guide/server/35-actor-membership/) explains the order of admission and completion.

### Host relocation and drain

Relocation changes an object's execution host; drain moves a host's workload elsewhere so the host can shut down. Application adapters capture and restore game state (`RoomState`, captured by `RoomRelocation`), while Framework transfers workload and routes. `runHost` in `server/shared/hosting.ts` requests public host relocation on the `drain` command and observes safe shutdown; the [Relocation guide](https://docs.zlink.systems/node/guide/server/37-relocation/) explains the procedure.

## Request flow

Requests in the example game follow this path. Reading the code along this path before adding or transferring a feature locates the places to change.

1. The client sends `POST /match` with `{playerId, mode}` to the API node. Omitted `mode` defaults to `duel`. `Matchmaker` pairs two requests of the same mode, prepares a Room through the Spot manager with `getOrCreate`, sends `PrepareRoom`, waits for `RoomPrepared`, and answers both with `{roomId, sessionEndpoint}`.
2. The client connects to that Session endpoint over STREAM and sends the first packet, `JoinRoomRequest`. `Session` checks the first packet name, calls `getOrCreate` for the Player Actor by `playerId`, binds it to the Session, and relays the original packet.
3. A new Actor starts in the Entry Spot `Entry`. The `JoinRoom` handler checks the identity and requests `joinSpot(roomId, ...).defer()`. `Room.onJoinedActor` broadcasts `RoomView` to the players in the Room by player ID, and `Delivery` forwards it through each bound Session.
4. `Move` and `Shoot` call `Room.move` and `Room.shoot`. A valid action broadcasts `RoomView`, and a winning shot also broadcasts `MatchEnded`; an invalid action sends `ActionRejected(Reason, RetryAfterMs)` to the requester through its bound Session. A positive `RetryAfterMs` is used only for a time-limit rejection.
5. After a reconnect, the new Session sends `JoinRoomRequest` again. The `Reconnect` handler of the Room that holds the Actor checks the identity and resends the view through the bound Session.
6. To replace a node, the `drain` command in `runHost` requests relocation. Framework takes the game state from `capture` in `RoomRelocation` and calls `restore` on another node.

## Developing from this sample

1. When creating a typed message, declare nullability and wire types in the shared contract.
   - Declare nullable fields as `T | null`. The template schema generator emits `{ type: "nullable", value }` for the packet. Use `?` separately to allow omission.
   - Encode 64-bit integers as decimal strings in JSON. Browser clients also send strings, for example `"handNumber": "42"`. [Message value rules](https://docs.zlink.systems/node/guide/server/20-channel-messaging/#12-message-value-rules)

Extend this template's domain to build a two-dimensional action server. Add domain state and rule decisions in `server/match/domain.ts`, message contracts in `server/shared/messages.ts`, and client-sendable packet names in the allowlist in `server/session/session.ts`. Add an observable scenario in `e2e/client.mts`, then register it in `server/shared/constants.ts`, `zlink.structure.json`, and the README scenario table. Keep roster membership in `server/match/roster.ts` and HTTP matchmaking in `server/lobby/matchmaker.ts`.

### Run the sample first

Before transferring anything, run the build and e2e once with the [Development commands](#development-commands) to confirm the downloaded sample works and to see its behavior. This result is the baseline for comparison. If it fails, compare the failure with Known issues in the [README](README.md) first.

### Features to transfer

Feature names match the feature table in the starter's `AGENTS.md`. Paths are relative to this directory. The starter has one Session node and the `connect` scenario only, so the last column lists what grows in the starter with each feature.

| Feature                   | File in this sample                                                                                                                                                                                    | What to transfer                                                                                                                                                                                                                                                                                            | What to grow in the starter alongside                                                                                                                                                                                                                  |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Typed messages            | `server/shared/messages.ts`                                                                                                                                                                            | The classes of the features you adopt: `MatchRequest`, `MatchResponse`, `JoinRoomRequest`, `PrepareRoom`, `RoomPrepared`, `MoveRequest`, `ShootRequest`, `RoomViewRequest`, `PlayerView`, `RoomView`, `ActionRejected`, `MatchEnded`; `SessionInfoRequest` and `SessionInfo` only if your client needs them | The packet names in `PacketNames`, the registration names in `Names`, and `Rejection` in `server/shared/constants.ts`                                                                                                                                  |
| Actor                     | `server/match/player.ts`                                                                                                                                                                               | `Player` with its admission-rejection handling, `PlayerFactory`, and `PlayerRelocation`, which uses an empty payload                                                                                                                                                                                        | A new `server/match/` project with `main.ts`, its `server/config/` files, and the Actor factory registration; a `match` entry in `NodeEntrypoints` in `server/shared/constants.ts`; the Actor declaration and the structure check                      |
| Spot                      | `server/match/spots.ts`, `server/match/domain.ts`                                                                                                                                                      | `Room` with admission and broadcast, and `RoomState` with the combat rules                                                                                                                                                                                                                                  | The Spot factory registration in `server/match/main.ts`; the dynamic `room` Spot and `nodes` declarations in `zlink.structure.json`, and the structure check, which asserts zero Spots in the starter, extended to compare them with the registrations |
| Entry and first admission | `Entry` in `server/match/spots.ts`; `JoinRoom` and `Reconnect` in `server/match/handlers.ts`                                                                                                           | `JoinRoom`: the identity check and the deferred join to the requested Room; `Reconnect`: the identity check and the state resend after reconnection                                                                                                                                                         | The Entry Spot registration and its `entry` declaration; a first-entry scenario and a `reconnect` scenario that compares state after reconnection                                                                                                      |
| Session binding           | `server/session/session.ts`                                                                                                                                                                            | The first-packet check, then find or create the Actor, bind, and relay the original typed packet, and the `SessionInfo` reply                                                                                                                                                                               | The same first-packet name as `JoinRoom`; transfer it into the starter's `session.ts`                                                                                                                                                                  |
| Host relocation           | `PlayerRelocation` in `server/match/player.ts`, `RoomRelocation` in `server/match/spots.ts`, `Control` in `server/shared/constants.ts` and the control loop in `runHost` of `server/shared/hosting.ts` | The snapshot adapters with `capture` and `restore`; the starter already has `drain` and `shutdown`                                                                                                                                                                                                          | The `preserveStateWith` registrations; the `update` scenario, which checks that connections and state survive a server replacement and that the replacement node accepts a new Room                                                                    |
| Dynamic dungeon           | `LobbyHttp` in `server/lobby/http.ts`                                                                                                                                                                  | The dynamic User Spot creation pattern; in this sample the API node creates a `Room` through `getOrCreate` for each pair                                                                                                                                                                                    | The dynamic `room` Spot declaration and the `Find room` edge in `zlink.structure.json`; the `lobby` scenario                                                                                                                                           |
| API node                  | `server/lobby/http.ts`, `server/lobby/matchmaker.ts`, `server/lobby/main.ts`                                                                                                                           | `LobbyHttp` with the HTTP endpoint, `Matchmaker` with the mode queues and UUID Room IDs, and the API node that is a mesh client                                                                                                                                                                             | A new `server/lobby/` project with its `server/config/lobby.json` (`httpEndpoint`, `sessionEndpoint`); a `lobby` entry in `NodeEntrypoints`; the API node (role `http-lobby`) and the `HTTP` edge in `zlink.structure.json`; the `lobby` scenario      |

The starter's `Dynamic dungeon` feature is the creation of a User Spot on demand. This sample uses the same pattern to create `Room`, so the row above describes Rooms.

### Transfer order and rules

Transfer one row at a time and run the build, the structure check, and the related e2e scenario after each. Add a scenario ID to the `Scenarios` list in `server/shared/constants.ts`, to `run.scenarios`, and to the selection examples in `run.commands` of `zlink.structure.json` together. Judge results by the replies and events actually received; do not make tests pass with fixed sleeps or longer deadlines.

Start with the message contracts. Define the classes in `messages.ts` first, then move each handler that fails to compile to the new messages. The build generates packet schemas from `server/shared`, so messages defined elsewhere are not registered. When you change the first-entry packet, update the first-packet check in `Session`, `JoinRoom`, and `Reconnect` to receive the same packet.

Keep each piece of state in the object that decides it. Positions, HP, accepted action sequences, phase, winner, and monotonic movement and fire timers belong in `RoomState`; prepared membership and admission belong in `RoomRoster`. The API node owns matchmaking only and is not relocated; `Entry` and `Player` keep no game state. When you change state fields, update `RoomState` and the `RoomRelocation` snapshot together. A missing field disappears after relocation, and the `update` scenario detects the loss.

Start the play nodes (match) and the session node before the API node: set the `sessionEndpoint` of the API node's configuration to the actual address that the Session reported in `READY.streamEndpoint`, then start the API node, which reports its bound address in `READY.httpEndpoint`. The e2e runner sets each play node's `roomCapacity` to one, so the replacement must accept the next Room while its peer hosts the relocated Room; deployment configurations allow several Rooms.

To name roles such as Match or Room differently from this sample, change the class names, `Names`, `server/config/`, and `zlink.structure.json` at once. Do the renaming in its own change, separate from transferring a feature, so failures are easier to trace.

If `update` fails after a transfer, first check whether the snapshot is missing any state, then use the message flow in [Debugging](#debugging) to find the first failing step.

## Development considerations

### State and message contracts

Use public npm packages at the versions pinned in `package.json`, and keep imports between this project's own modules relative. Process typed messages with the default Framework JSON serializer so processes use the same contract; the build generates the packet schemas and `server/shared/hosting.ts` loads them. Limit direct serialization in relocation adapters to application snapshots, keeping management of Framework execution state separate from game state.

Manage each game fact, such as a player's HP, in the object responsible for changing it. Store player IDs in the Room, without assuming an Actor object reference remains usable after movement; host relocation does not repeat `onJoinedActor` on the target, so a Spot cannot rely on a stored reference for later delivery. Reply to the requesting Actor through the handler's bound Session, and push to other players by addressing the Actor by player ID. Session binding owns Actor identity, and game state contains only player IDs. Node.js typed handlers currently receive the fields without the declared class (#1731), so `Delivery` restores the class from a packet-name table before forwarding; keep that table in step with the pushes you add. Keep the Message Follow duration and the derived `Limits.safeShutdownMs` observation deadline in `server/shared/constants.ts`.

### Asynchronous execution and lifecycle

Await public asynchronous calls as the template does, and do not block handler execution with synchronous I/O or busy loops. Since `SpotWide` limits execution over the same state, do not protect that state again with another lock or queue. Awaiting can retain the turn, so do not await work that requires that turn to finish, such as a request back to the same Spot; perform long-running work outside handlers. The [Execution model](https://docs.zlink.systems/node/guide/server/32-execution-model/) explains these execution boundaries.

Keep type registration and per-instance callbacks in their defined lifecycle phases. Apply the User Spot contract to `Room`, which is created on demand by its ID; [Activation and lifetime](https://docs.zlink.systems/node/guide/server/34-activation-lifetime/) explains creation and initialization. Use `joinSpot(...).defer()` and the public completion callback for Room admission, and relocation with runtime observations for host shutdown, so request acceptance is not mistaken for completion.

### Reconnection and failure handling

Reconnect with the same Actor ID and bind the new Session to continue using the existing Room state. Framework manages current placement, so do not add an application route cache or reset state during reconnect. Backpressure is the behavior that delays or rejects calls when processing capacity is unavailable; observe the public results described in the [Backpressure guide](https://docs.zlink.systems/node/guide/server/33-backpressure/).

Investigate Framework failures using actual replies, events, and lifecycle results. Internal APIs, reflection, raw frames, private codecs, extra pollers, fixed sleeps, transport retries, increased deadlines, and weakened assertions do not verify the failing public operation and must not be added as fixes. Write code comments in English and exclude execution and build artifacts in `.logs/`, `dist/`, and `node_modules/` from commits.

## Debugging

### Logs for each run

Preserve the first failing run and read its logs before deciding whether to run it again. An intermittent failure is an observed defect; a subsequent pass does not invalidate it. `.logs/run-<id>/` contains effective settings written by `e2e/runner.ts` at node startup and logs for each node.

Settings files are `lobby.json`, `matchA.json`, `matchB.json`, and `session.json`. `NodeProcess` in `e2e/runner.ts` records diagnostic stderr in `<node>-<n>.err.log` and readiness/control stdout in `<node>-<n>.out.log`, where `<n>` counts the processes started in the run; a replacement gets files with a later `<n>`. The client packets each scenario received are in `<scenario>-<suffix>.jsonl`. Docker command logs of the run are `docker-<label>.log`, and local build output is in `.logs/run-<id>/build.log`. The shell runner writes Docker build, Location server, and outer cleanup logs to `.logs/docker-<project>/`. The `.out.log` file also contains `ZLINK_E2E_DIAG` JSON lines with ISO UTC timestamps for process spawn, READY wait start, READY receipt, and READY timeout; timeout records include the last received line and its timestamp.

### Diagnostic levels

`runHost` in `server/shared/hosting.ts` enables message flow, which records the stages from message receipt to completion, with this setting.

```typescript
builder.configureDispatch().messageFlow('normal');
```

`normal` records receive, dispatch, and completion stages and errors. The accepted modes are `off`, `errors`, `normal`, and `detailed`; use `detailed` only for the investigation scope that needs it, because it records more.

`server/shared/config.ts` defines no diagnostics key, so change the hosting call, rebuild, and restart to apply startup settings. This project's stdin controls do not change the mode at runtime. [Monitoring](https://docs.zlink.systems/node/guide/server/26-monitoring/) and [Observability diagnostics](https://docs.zlink.systems/node/reference/08-observability-diagnostics/) describe diagnostic records and settings.

### Message flow investigation

`server/shared/diagnostics.ts` writes each diagnostic record to stderr as one JSON line, so inspect message flow in node `.err.log` files; the template creates no separate flow file. A record's `flow` value identifies a message across nodes, and `corr` relates request and reply records. The `body` field starts with `zlink flow:`; failures have `outcome=failed`, `error_type`, and `error_message`.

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

## Client connection

The [README client connection section](README.md#client-connection) owns the shared client installation table and minimal TypeScript example. The Session `players` listener defaults to `ws://127.0.0.1:0` in `server/config/session.json` (WebSocket root path `/`, OS-assigned port). Use its actual STREAM address from `READY`; mesh and Location server are internal endpoints. External clients need a running deployment with a reachable interface and exposed port; HTTPS web clients require `wss://`.

Start with two same-mode `POST /match` requests on the API node's HTTP endpoint. Use each returned `sessionEndpoint` and assigned `roomId` for the first STREAM packet, `JoinRoomRequest`; successful entry produces `MatchFound` and `RoomView` pushes. Keep the API node's advertised Session address consistent with Session READY. Register push handlers before sending with `send(...).submit()`; do not turn admission into request/reply. Request `SessionInfoRequest` only after Actor binding. Retain the default typed JSON path and validate identity before binding when adding authentication.

Match connector versions to `package.json` dependencies `@zlink-systems/framework` and `@zlink-systems/stream-connector`; check examples against the public connector source and pinned package. Preserve the endpoint, HTTP preconditions, packet names, and push/reply distinction when updating the README.

## Run the server and e2e

Run `./run-server.sh` or `.\run-server.cmd` to build and start the local nodes and the Location server. Use the WebSocket endpoint printed by `Server ready` and stop the server with Ctrl+C. In another terminal, `./run-e2e.sh` or `.\run-e2e.cmd` detects that server and runs compatible scenarios. Stop the server for full Docker isolation. On PowerShell 7 the corresponding scripts are `run-server.ps1` and `run-e2e.ps1`.

Node stdout, stderr, Framework message-flow files and failure details are under `.logs/run-<id>/`. Docker build and cleanup logs are under `.logs/docker-<project>/`. Use the log paths printed by each command.
