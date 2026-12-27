# MyGame FPS development guide

## Client connection

[README Client connection](README.md#client-connection) owns the client endpoint, first flow, connector choices and C++ example. Keep it consistent with this template's `server/config`, startup readiness, `e2e/client.hpp`, `e2e/scenarios.hpp` and DTOs. Use `bootstrap.cmake` key `ZLINK_FRAMEWORK_CPP_VERSION` for release matching; do not hardcode a release in these documents. Preserve the first operation and send/push semantics, and verify examples against the public connector API.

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

Details: [Responsibilities of Play and API Nodes](https://docs.zlink.systems/cpp/guide/server/03-concepts/#10-stateful-game-nodes-and-the-http-lobby)

## New game projects

This template is a reference. To build a new game, create a new project and design its nodes, Spots, Actors and messages for that game, using this template's structure and rules as reference. Keep this template intact as you build the new project.

## Server and e2e commands

Run one scenario with `./run-e2e.sh --scenario matchmaking`. Close the connection only after receiving the reply to the last request. The server may miss a send that is immediately followed by close.

Use `./run-server.sh` in Bash or `.\run-server.cmd` on Windows to build and start the Location server and the nodes. The foreground process prints the client address and stops its children on Ctrl+C. In another terminal, use `./run-e2e.sh` or `.\run-e2e.cmd` to attach through `.logs/server.json` or start an isolated Docker run. The runner reports which scenarios require isolation. Each run writes node stdout, stderr, Framework message-flow and failure details under `.logs/run-<id>/`. See [README](README.md) for prerequisites and options.

## Project and development

Extend this template's domain to build an FPS server. This C++20 project runs a Session node, play nodes A and B (match), and an etcd Location Store backed by the Location server. Entry Spots forward players to a fixed Matchmaking User Spot; same-mode players join dynamic Room User Spots. Public Framework and connector packages are pinned to 0.35.0 in `bootstrap.cmake`. The [README](README.md) owns execution, deployment and known issues; [zlink.structure.json](zlink.structure.json) describes the initial topology and ordered scenarios.

Run from this project root with Docker Compose v2 and Linux containers:

```sh
./run-e2e.sh --build-only
./run-e2e.sh
./run-e2e.sh --scenario matchmaking,hit,wall,input,reconnect,update
./run-e2e.sh --check-structure
```

PowerShell 7 provides the same commands:

```powershell
pwsh -NoProfile -File ./run-e2e.ps1 -BuildOnly
pwsh -NoProfile -File ./run-e2e.ps1
pwsh -NoProfile -File ./run-e2e.ps1 -Scenario matchmaking,hit,wall,input,reconnect,update
pwsh -NoProfile -File ./run-e2e.ps1 -CheckStructure
```

For host process debugging, install a C++20 compiler (GCC 13 or later, or Visual Studio 2022 17.4 or later in a Visual Studio developer shell on Windows), CMake 3.24 or later, and Ninja. Add `--local` or `-Local`; after a local build, `--no-build` or `-NoBuild` skips compilation. Keep scenario assertions and inspect the first failure before rerunning.

## Modules and extension points

1. When creating a typed message, declare nullability and wire types in the shared contract.
   - Use `std::optional<T>` in the DTO for nullable fields. To allow omission, separately mark the field `zlink::json::defaulted` in `dto_traits`.
   - Encode 64-bit integers as decimal strings in JSON. Browser clients also send strings, for example `"handNumber": "42"`. [Message value rules](https://docs.zlink.systems/cpp/guide/server/20-channel-messaging/#12-message-value-rules)

- `server/shared/contracts.hpp`: typed client and internal contracts, action limits and protocol names. `server/match/domain.hpp`: Vec3, closed slab ray/AABB intersection, static map, spawn points, player boxes and RoomState. `server/match/matchmaking.hpp`: mode queues and Room ID sequence state used by the Entry Matchmaking Spot.
- `server/match/domain.hpp` (`RoomState`): authoritative positions, HP, phase, winner, shared sequences, movement budgets, fire cooldowns and hit selection. Extend this domain for weapons, scoring and match rules. Production time is monotonic; only the domain constructor accepts a test clock. Snapshot values contain remaining milliseconds instead of process clock readings.
- `server/match/player.hpp` and `server/match/spots.hpp`: Entry, Matchmaking, Room, Player Actor, handlers and relocation adapters. Keep Framework callbacks out of the domain.
- `server/session/session.hpp`: connection callbacks, Actor binding and client packet allowlist. Treat the claimed `QueueRequest.playerId` as untrusted and authenticate it before binding. Do not relay internal assignment or result packets from clients.
- `server/shared/config.hpp` and `server/shared/hosting.hpp`: process settings, hosting, diagnostics, drain and shutdown observation. Keep Framework ownership of routing, membership, binding and relocation.
- `e2e/scenarios.hpp`: client observations for matchmaking, hit, wall, input, reconnect and update. `e2e/domain_test.cpp`: domain boundaries, run before the scenarios and as `my-game-domain-test`. `e2e/structure.hpp`: descriptor and configuration checks before infrastructure starts. `e2e/client.hpp`, `process.hpp` and `world.hpp`: client, process and infrastructure lifecycle.

## Domain ownership and asynchronous execution

RoomState is the only owner of movement budget, fire interval and closest-hit decisions. Y is up; map bounds and fixed wall AABBs are shared server constants. Movement uses the feet-position segment. Feet remain at Y=0; nonzero `delta.y` is rejected as `vertical-move`. Jumping and gravity are not implemented. Contact with a box face counts as intersection, and a wall wins equal-distance ties. Accepted misses and wall-blocked shots consume sequence and cooldown. Rejected inputs leave state and timing unchanged. RoomView exposes last sequences so clients continue after reconnect.

Current server state determines hits. The template includes no lag compensation, projectiles or client prediction. Extend the existing geometry, rules and typed contracts instead of adding another decision owner in handlers or clients.

Keep game state in the Spot domain and use public Actor and Spot APIs. Framework execution serializes handler turns; do not add another lock, queue or generation check for the same execution permission. Do not synchronously wait for infrastructure inside a handler turn. Public async calls from application handlers remain permitted. Relocation adapters serialize game state; Framework owns host transfer, location and route continuity. Validate relocation completion and safe shutdown observations, not command acceptance alone.

## Public API references

Use the [ZLink documentation](https://docs.zlink.systems/), [C++ server guide](https://docs.zlink.systems/cpp/guide/server/), [API reference](https://docs.zlink.systems/cpp/reference/) and [agent index](https://docs.zlink.systems/llms.txt). Check current documentation against the pinned package before using an API. Entry, Spot, Actor, Session, Location / lease operations use public Framework APIs and default typed serialization. Do not use private APIs, raw frames or an application routing workaround.

The pinned 0.35.0 headers do not match the documented typed `SessionInfoRequest` reply example: STREAM write/reply calls accept `zlink::message_t`, `fx::message_t::from(T)` returns a typed wrapper, and `submit()` returns `void`. Preserve request/reply semantics and default typed serialization; do not turn the reply into a push or add manual encoding to work around the public contract mismatch.

## Diagnostics and defects

Dispatch diagnostics use Normal mode in `server/shared/hosting.hpp`; node stderr contains message-flow records. Preserve the first `.logs/run-<id>/` settings, stdout and stderr before modifying or rerunning a failing case. Compare operation, Actor, flow/corr and transition order between passing and failing traces. A single isolated failure remains a defect even if a later run passes. Preserve startup exceptions when no flow record exists yet.

For local Spot discovery diagnostics, set `ZLINK_DEBUG_FRAMEWORK_SPOT_DISCOVERY=1` before launching nodes. Docker nodes do not inherit arbitrary host environment variables. Do not change timeout, fixed waits or assertions to hide failures. The runner cleans up its own processes and Compose project; retain cleanup errors and do not stop other workloads.

If a documented public API fails, preserve package version, OS, command or minimal public API reproduction, expected result, first node exception and relevant flow/corr records. Check [existing issues](https://github.com/zlinksystems/zlink/issues) before proposing a report. Remove credentials and private data. Show the draft to the developer before publishing an issue; document confirmed affected versions in the README's Known issues.
