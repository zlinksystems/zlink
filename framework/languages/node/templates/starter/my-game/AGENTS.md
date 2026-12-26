# MyGame development guide

## Rules for AI

### Use this template as a reference

This template is a reference. To build a new game, create a new project and design its nodes, Spots, Actors and messages for that game, using this template's structure and rules as reference; do not rename or edit this template in place into the game.

### Server design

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

Details: [Responsibilities of Play and API Nodes](https://docs.zlink.systems/node/guide/server/03-concepts/#10-stateful-game-nodes-and-the-http-lobby)

This Node.js 22 starter provides one Session node, Location server hosting, diagnostics, stdin control, and a connection e2e runner. It has no game state or game packets. [README](README.md) owns build, run, and deployment instructions.

## Node responsibilities

| Module                      | Responsibility and extension point                                                            |
| --------------------------- | --------------------------------------------------------------------------------------------- |
| `server/session/main.ts`    | Register STREAM and the mesh listener; add registrations when introducing application objects |
| `server/session/session.ts` | Connection callbacks; add authentication and application packet handling                      |
| `server/shared/`            | Settings, hosting, and the single `Control` marker definition                                 |
| `e2e/client.mts`            | Observable scenarios; add new scenario IDs to `Scenarios` and the descriptor together         |
| `e2e/runner.ts`             | Start nodes, capture logs, and clean up owned resources                                       |
| `e2e/structure.ts`          | Check actual configuration and registration declarations before startup                       |

`zlink.structure.json` describes initial composition, not runtime placement. This starter declares no application channels or Spots. When adding them, extend the checker to compare their names and types with registration constants.

## Development from samples

1. When creating a typed message, declare nullability and wire types in the shared contract.
   - Declare nullable fields as `T | null`. The template schema generator emits `{ type: "nullable", value }` for the packet. Use `?` separately to allow omission.
   - Encode 64-bit integers as decimal strings in JSON. Browser clients also send strings, for example `"handNumber": "42"`. [Message value rules](https://docs.zlink.systems/node/guide/server/20-channel-messaging/#12-message-value-rules)

Download and run a structure from [ZLink Start](https://zlink.systems/start) before introducing its features here. The sample collection contains nine structures in five server languages. Keep the sample separate and transfer only the registrations, application state, and tests required by your feature.

Choose the sample according to the composition your game needs.

| Structure                | Selection criterion                                                  |
| ------------------------ | -------------------------------------------------------------------- |
| `board-tables`           | Table-based board games with player Actors and a shared table Spot   |
| `match-entry-lobby`      | STREAM entry, matchmaking, and dynamically allocated match rooms     |
| `match-http-lobby`       | HTTP matchmaking followed by STREAM room entry                       |
| `morpg-lobby-instances`  | Party formation in a lobby followed by a private dungeon             |
| `morpg-channel-town`     | Town channels, parties, and private dungeon instances                |
| `morpg-fields-instances` | Shared fields across nodes, border visibility, and party dungeons    |
| `mmo-world-channels`     | Separate worlds with their own storage and switchable field channels |
| `mmo-megaserver`         | Additional region instances when one region reaches capacity         |
| `mmo-seamless`           | Continuous movement across zone boundaries and border subscriptions  |

The feature paths below are relative to the ZLink repository's `framework/languages/node/templates/`. In a downloaded sample, use the portion after `<structure>/my-game/`. Short companion paths refer to the main file's directory or the explicitly named project root.

| Feature                               | Sample file and work to transfer                                                                                                                                     |
| ------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Spot                                  | `board-tables/my-game/server/table/infrastructure/table.ts`: table-owned state and admission; register it in `board-tables/my-game/server/table/main.ts`             |
| Actor                                 | `board-tables/my-game/server/table/infrastructure/player.ts`: minimal player Actor, join completion, and factory                                                     |
| Entry and first admission             | `morpg-channel-town/my-game/server/shared/entry.ts`: first-packet handler and deferred Town join                                                                     |
| Session binding                       | `board-tables/my-game/server/session/session.ts`: find/create, bind, and relay the original typed packet                                                             |
| Host relocation                       | `board-tables/my-game/server/table/infrastructure/table.ts`: relocation adapter capture/restore; pair with `e2e/client.mts` update checks                            |
| Dynamic dungeon                       | `morpg-lobby-instances/my-game/server/lobby/spots.ts`: getOrCreate and preparation; pair with `server/instance/dungeon.ts` and `server/instance/main.ts`             |
| World/channel selection               | `mmo-world-channels/my-game/server/channel/handlers.ts`: ChangeChannel handler uses deferred membership changes; inspect `server/accounts/main.ts` for world listing |
| Channel pub/sub and seamless movement | `mmo-seamless/my-game/server/zone/zone.ts`: border subscription/publication; pair with `handlers.ts` for delivery and `player.ts` for movement                       |
| API node (matchmaking)                | `match-http-lobby/my-game/server/lobby/http.ts`: HTTP endpoint; pair with `matchmaker.ts` for matching; room creation is in `http.ts`                                |
| Typed messages                        | `board-tables/my-game/server/shared/messages.ts`: shared packet classes                                                                                              |

The channels in `mmo-world-channels` are player-selected game spaces within a world. They differ from messaging subscription channels, and that sample registers no pub/sub subscriptions. Use the actual registrations and handlers in `mmo-seamless` for border messaging subscriptions.

After each addition, extend settings and registrations, `zlink.structure.json`, its checker, and e2e together. Keep game rules in Domain/Application modules when they appear; put Framework callbacks and transport adapters under Infrastructure/ZLink. Do not create empty layers in this starter.

The build generates packet schemas with `scripts/generate-framework-json-schemas.mjs` and hosting registers them. When adding typed packets, follow the sample handler's packet-name-to-class restoration (#1731); this starter registers no typed handlers.

## Public API boundaries

Use the [documentation](https://docs.zlink.systems/), [Node.js server guide](https://docs.zlink.systems/node/guide/server/), [API reference](https://docs.zlink.systems/node/reference/), and [agent index](https://docs.zlink.systems/llms.txt). Check API availability against `package.json` because online guides may describe a newer release.

Use public APIs and the Framework default typed JSON serializer. Do not introduce reflection, internal APIs, raw frames, manual codecs, sleeps, retries, extended deadlines, or weakened assertions to compensate for a Framework failure.

Each fact has one state owner. When gameplay is added, replies inside an Actor handler go through that Actor's bound Session. Other pushes address the Actor by player ID; the receiving Actor handler forwards them through its bound Session. A Spot must not retain Actor references for later delivery because host relocation does not repeat `onJoinedActor` on the target. Framework owns routing, leases, execution gates, and membership; relocation adapters capture application state only.

## Run the server and e2e

Run one scenario with `./run-e2e.sh --scenario connect`. Close the connection only after receiving the reply to the last request. The server may miss a send that is immediately followed by close.

Run `./run-server.sh` or `.\run-server.cmd` to build and start the local nodes and the Location server. Use the WebSocket endpoint printed by `Server ready` and stop the server with Ctrl+C. In another terminal, `./run-e2e.sh` or `.\run-e2e.cmd` detects that server and runs compatible scenarios. Stop the server for full Docker isolation. On PowerShell 7 the corresponding scripts are `run-server.ps1` and `run-e2e.ps1`.

Node stdout, stderr, Framework message-flow files and failure details are under `.logs/run-<id>/`. Docker build and cleanup logs are under `.logs/docker-<project>/`. Use the log paths printed by each command.

## Changes and verification

Run the README commands from this directory. For debugger attachment, use `--local` or `-Local` and attach to the spawned node process. The `connect` scenario owns the current smoke check; add gameplay scenarios without replacing it. Preserve received-result assertions and check failure exit codes as well as success.

Use OS-assigned ports, unique Location server key prefixes, and unique Compose projects. Clean up only resources created by the run. A cleanup error or an intermittent failure is a failure; preserve the first logs before another run.

The runner owns the run result and preserves both connection and connector cleanup failures. It reports the scenario exception before cleanup errors and returns exit 1 for either kind of failure. Node, container, and Location server cleanup continue after an individual cleanup error.

## Debugging settings

`runHost` enables dispatch diagnostics at `Normal` and writes Framework message flow to node stderr. The runner also collects those records in the node's `*.flow.log` file. Node stdout and stderr are stored separately as `session-0.out.log` and `session-0.err.log` under `.logs/run-<id>/`. Keep the existing flow listener. The `.out.log` file also contains `ZLINK_E2E_DIAG` JSON lines with ISO UTC timestamps for process spawn, READY wait start, READY receipt, and READY timeout; timeout records include the last received line and its timestamp.

Read the first exception and the preceding flow/correlation records. A connection-only run may contain no application message-flow events because it dispatches no game packets. Startup failures before dispatch must retain their exception and stack.

For supplementary local tracing, set the parent process environment before running.

```powershell
$env:ZLINK_DEBUG_FRAMEWORK_RELOCATION = "1"
```

Bash uses `export ZLINK_DEBUG_FRAMEWORK_RELOCATION=1`. Docker nodes do not inherit host variables; add diagnostic environment values explicitly to node creation when required. This version-specific switch is for diagnosis, not routing.

## Defect reporting

Compare public API usage with the guide and a working sample first. Preserve the pinned versions, OS, reproduction command, first node failure, and flow/correlation records. Check existing [ZLink issues](https://github.com/zlinksystems/zlink/issues) and record the matching issue number in README Known issues. If a coding agent prepares a new public issue, show its body to the developer before publication. Remove credentials and personal information from attached logs.

## Client connection

The [README client connection section](README.md#client-connection) owns the shared client installation table and minimal TypeScript example. The Session `players` listener defaults to `ws://127.0.0.1:0` in `server/config/session.json` (WebSocket root path `/`, OS-assigned port). Use its actual STREAM address from `READY`; mesh and Location server are internal endpoints. External clients need a running deployment with a reachable interface and exposed port; HTTPS web clients require `wss://`.

The starter has no game DTOs, packet handlers, Actors, or application login. The public connector performs the STREAM handshake; the client scenario connects and closes. Add typed contracts, server handlers, and tests before sending game packets.

Match connector versions to `package.json` dependencies `@zlink-systems/framework` and `@zlink-systems/stream-connector`; check examples against the public connector source and pinned package. Preserve the endpoint, HTTP preconditions, packet names, and push/reply distinction when updating the README.
