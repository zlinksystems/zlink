# MyGame development guide

## Client connection

Use [Client connection in README](README.md#client-connection) for this template's endpoint, first application flow, connector choices and Java example. Keep the endpoint and packet order consistent with `server/config/`, Session startup, shared DTOs and the e2e client. Register push handlers before sending; preserve the documented join and HTTP preconditions. Use the published WebSocket endpoint for browser, WebGL and Cocos Creator web targets. Use the release pinned by `build.gradle.kts` extra `frameworkVersion` for connectors and `bindingVersion` for the binding; `<version>` and `<binding-version>` in this file refer to those keys. Do not add literal release versions or copy engine sample packets into this template.

## Use this template as a reference

This template is a reference. To build a new game, create a new project and design its nodes, Spots, Actors and messages for that game, using this template's structure and rules as reference; do not rename or edit this template in place into the game.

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

Details: [Responsibilities of Play and API Nodes](https://docs.zlink.systems/java/guide/server/03-concepts/#10-stateful-game-nodes-and-the-http-lobby)

This Java 25 starter provides one Session node, Location server hosting, diagnostics, stdin control, and a connection e2e runner. It has no game state or game packets. [README](README.md) owns build, run, and deployment instructions.

## Local server and E2E

Run one scenario with `./run-e2e.sh --scenario connect`. Close the connection only after receiving the reply to the last request. The server may miss a send that is immediately followed by close.

Start the server with `./run-server.sh` or `.\run-server.cmd` on Windows. Use its reported `ws://` endpoint and press Ctrl+C in its terminal to stop the nodes and the Location server.

Run `./run-e2e.sh` or `.\run-e2e.cmd` in another terminal. The runner attaches using `.logs/server.json` while the server is running and otherwise starts an isolated Docker stack. The [README](README.md#local-server) describes the checks that require isolation. Use `.logs/run-<id>/` for stdout, stderr, Framework message-flow logs and failure details. Docker build and cleanup output is under `.logs/docker-*/`.

## Node responsibilities

| Module | Responsibility and extension point |
| --- | --- |
| `server/session/src/main/java/MyGame/session/Program.java` | Register STREAM and the mesh listener; add registrations when introducing application objects |
| `server/session/src/main/java/MyGame/session/PlayerSession.java` | Connection callbacks; add authentication and application packet handling |
| `server/shared/` | Settings, hosting, and the single `Control` marker definition |
| `e2e/src/main/java/MyGame/e2e/Scenarios.java` | Observable scenarios; add new scenario IDs to `Scenario` and the descriptor together |
| `e2e/src/main/java/MyGame/e2e/Nodes.java` | Start nodes, capture logs, and clean up owned resources; Program reports cleanup failures after scenario failures |
| `e2e/src/main/java/MyGame/e2e/Structure.java` | Check actual configuration and registration declarations before startup |

`zlink.structure.json` describes initial composition, not runtime placement. This starter declares no application channels or Spots. When adding them, extend the checker to compare their names and types with registration constants.

## Development from samples

1. When creating a typed message, declare nullability and wire types in the shared contract.
   - Mark a nullable record component with `@Nullable`. Use `@ZLinkJsonOptional` separately to allow omission.
   - Encode 64-bit integers as decimal strings in JSON. Browser clients also send strings, for example `"handNumber": "42"`. [Message value rules](https://docs.zlink.systems/java/guide/server/20-channel-messaging/#12-message-value-rules)

Download and run a structure from [ZLink Start](https://zlink.systems/start) before introducing its features here. The sample collection contains nine structures in five server languages. Keep the sample separate and transfer only the registrations, application state, and tests required by your feature.

Choose the sample according to the composition your game needs.

| Structure | Selection criterion |
| --- | --- |
| `board-tables` | Table-based board games with player Actors and a shared table Spot |
| `match-entry-lobby` | STREAM entry, matchmaking, and dynamically allocated match rooms |
| `match-http-lobby` | HTTP matchmaking followed by STREAM room entry |
| `morpg-lobby-instances` | Party formation in a lobby followed by a private dungeon |
| `morpg-channel-town` | Town channels, parties, and private dungeon instances |
| `morpg-fields-instances` | Shared fields across nodes, border visibility, and party dungeons |
| `mmo-world-channels` | Separate worlds with their own storage and switchable field channels |
| `mmo-megaserver` | Additional region instances when one region reaches capacity |
| `mmo-seamless` | Continuous movement across zone boundaries and border subscriptions |

The feature paths below are relative to the ZLink repository's `framework/languages/java/templates/java/`. In a downloaded sample, use the portion after `<structure>/my-game/`. Short companion paths refer to the main file's directory or the explicitly named module root.

| Feature | Sample file and work to transfer |
| --- | --- |
| Spot | `board-tables/my-game/server/table/src/main/java/MyGame/table/Table.java`: table-owned state and admission; register it in `Program.java` |
| Actor | `board-tables/my-game/server/table/src/main/java/MyGame/table/Player.java`: minimal player Actor and join completion; pair with `PlayerFactory.java` |
| Entry and first admission | `morpg-channel-town/my-game/server/shared/src/main/java/MyGame/admission/EntryActions.java`: first-packet handler and deferred Town join; pair with `Entry.java` |
| Session binding | `board-tables/my-game/server/session/src/main/java/MyGame/session/GameSession.java`: find/create, bind, and relay the original typed packet |
| Host relocation | `board-tables/my-game/server/table/src/main/java/MyGame/table/TableTransfer.java`: capture/restore of application state; pair with `PlayerTransfer.java` and the update scenario in `e2e/src/main/java/MyGame/e2e/Scenarios.java` |
| Dynamic dungeon | `morpg-lobby-instances/my-game/server/lobby/src/main/java/MyGame/lobby/Party.java`: getOrCreate and preparation; pair with `server/instance/src/main/java/MyGame/instance/Dungeon.java` and `Program.java` |
| World/channel selection | `mmo-world-channels/my-game/server/channel/src/main/java/MyGame/channel/Actions.java`: `change` uses a deferred Spot join; inspect `server/accounts/src/main/java/MyGame/accounts/Program.java` for world listing |
| Channel pub/sub and seamless movement | `mmo-seamless/my-game/server/zone/src/main/java/MyGame/border/BorderRoutes.java`: border subscription handlers; pair with `MyGame/zone/Zone.java` for publication and `MyGame/zone/Actions.java` for movement |
| API node (matchmaking) | `match-http-lobby/my-game/server/lobby/src/main/java/MyGame/lobby/infrastructure/HttpLobby.java`: HTTP endpoint; pair with `application/Matchmaker.java` and `infrastructure/ZLinkRooms.java` |
| Typed messages | `board-tables/my-game/server/shared/src/main/java/MyGame/JoinTableRequest.java`: shared packet records; other records sit beside it |

The channels in `mmo-world-channels` are player-selected game spaces within a world. They differ from messaging subscription channels, and that sample registers no pub/sub subscriptions. Use the actual registrations and handlers in `mmo-seamless` for border messaging subscriptions.

After each addition, extend settings and registrations, `zlink.structure.json`, its checker, and e2e together. Keep game rules in application modules apart from the Framework callbacks and transport adapters that call them. Do not create empty layers in this starter.

`Hosting.configure` registers the Location Store explicitly with `options.addLocationStore` once per node. A Spring Store bean alone does not register it with Framework. Keep Store registration in this shared hosting setup; role configurers must not register it again.

## Public API boundaries

Use the [documentation](https://docs.zlink.systems/), [Java server guide](https://docs.zlink.systems/java/guide/server/), [API reference](https://docs.zlink.systems/java/reference/), and [agent index](https://docs.zlink.systems/llms.txt). Check API availability against `build.gradle.kts` because online guides may describe a newer release.

Use public APIs and the Framework default typed JSON serializer. Do not introduce reflection, internal APIs, raw frames, manual codecs, sleeps, retries, extended deadlines, or weakened assertions to compensate for a Framework failure.

Each fact has one state owner. When gameplay is added, replies inside an Actor handler go through that Actor's bound Session. Other pushes address the Actor by player ID; the receiving Actor handler forwards them through its bound Session. A Spot must not retain Actor references for later delivery because host relocation does not repeat `onJoinedActor` on the target. Framework owns routing, leases, execution gates, and membership; relocation adapters capture application state only.

## Changes and verification

Run the README commands from this directory. For debugger attachment, use `--local` or `-Local` and inspect the node logs in the run log directory. The `connect` scenario owns the current smoke check; add gameplay scenarios without replacing it. Preserve received-result assertions and check failure exit codes as well as success.

Use OS-assigned ports, a separate Location server for each run, and unique Compose projects. Clean up only resources created by the run. A cleanup error or an intermittent failure is a failure; preserve the first logs before another run.

`Program` prints the scenario failure first and then any failure from `Nodes.close`, which collects every cleanup error; either kind makes the exit code 1.

## Debugging settings

`Hosting.configure` enables dispatch diagnostics at `Normal` and writes Framework message flow to node stderr. Node stdout and stderr are stored separately as `session-stdout.log` and `session-stderr.log` under `.logs/run-<id>/session-<id>/`. Do not add a second flow listener.

Read the first exception and the preceding flow/correlation records. A connection-only run may contain no application message-flow events because it dispatches no game packets. Startup failures before dispatch must retain their exception and stack.

For supplementary STREAM connector tracing in the e2e runner, set `ZLINK_JAVA_STREAM_TRACE=1` in the parent process environment before a `--local` run. The Docker runner and nodes do not inherit host variables; add diagnostic environment values explicitly to the Compose service or node creation when required. This version-specific switch is for diagnosis, not routing.

## Defect reporting

Compare public API usage with the guide and a working sample first. Preserve the pinned versions, OS, reproduction command, first node failure, and flow/correlation records. Check existing [ZLink issues](https://github.com/zlinksystems/zlink/issues) and record the matching issue number in README Known issues. If a coding agent prepares a new public issue, show its body to the developer before publication. Remove credentials and personal information from attached logs.
